"""Canonical NSRDB Patch Reconciliation & Anti-Join Verification.

Executes Step 1 to Step 4 of the Final Canonical NSRDB Patch Reconciliation:
1. Inspects raw staged objects in s3://solar-fleet-data-dev-dce2bda6/raw/nsrdb_patches/year=2020/
2. Formats and loads annual patch data into isolated Redshift staging table:
   solar_analytics.staging_nsrdb_patches_2020
3. Executes exact anti-join against solar_analytics.fact_weather_hourly:
   - Proves 28,903 existing overlaps
   - Proves 6,233 genuinely missing records
   - Validates zero duplicate keys
   - Compares overlapping measurement values
4. Populates isolated delta table: solar_analytics.delta_nsrdb_missing_2020
   (Contains ONLY the 6,233 missing rows; zero canonical fact mutations)
"""
import csv
import io
import os
import sys
from datetime import datetime
import boto3

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from scripts.load_real_5y_redshift import RedshiftPublisher

SITE_LOCATION_MAP = {
    "10": {
        "weather_location_key": 1,
        "tz": "America/Denver",
        "name": "Golden (RSF)"
    },
    "1202": {
        "weather_location_key": 2,
        "tz": "America/Denver",
        "name": "Denver Airport"
    },
    "1275": {
        "weather_location_key": 3,
        "tz": "America/Phoenix",
        "name": "Phoenix Mesa"
    },
    "2105": {
        "weather_location_key": 4,
        "tz": "Pacific/Honolulu",
        "name": "Maui Ocean Center"
    }
}

def clean_float(val, min_val=None, max_val=None):
    if val is None or str(val).strip() == "" or str(val).strip() in ("-999", "-999.0", "-99.0"):
        return None
    try:
        f = float(val)
        if min_val is not None and f < min_val:
            return None
        if max_val is not None and f > max_val:
            return None
        return f
    except ValueError:
        return None

def main():
    pub = RedshiftPublisher()
    s3 = boto3.client("s3", region_name=pub.config.aws_region)
    bucket = pub.bucket
    kms_key = "arn:aws:kms:us-east-1:458563125213:key/6bc2eddb-4952-46fb-a184-e5e6ab17ac2d"

    print("=" * 80)
    print("STEP 1: INSPECTING RAW STAGED DATA IN S3")
    print(f"Bucket: {bucket}")
    print(f"Prefix: raw/nsrdb_patches/year=2020/")
    print("=" * 80)

    patch_prefix = "raw/nsrdb_patches/year=2020/"
    res = s3.list_objects_v2(Bucket=bucket, Prefix=patch_prefix)
    contents = res.get("Contents", [])
    print(f"Found {len(contents)} staged patch files.")
    assert len(contents) == 4, f"Expected 4 staged patch files, found {len(contents)}"

    staged_records = []
    file_inspection = {}

    for obj in contents:
        key = obj["Key"]
        size = obj["Size"]
        etag = obj["ETag"].strip('"')
        head = s3.head_object(Bucket=bucket, Key=key)
        meta = head.get("Metadata", {})
        site_id = meta.get("site_id")
        
        # Download and inspect CSV
        resp = s3.get_object(Bucket=bucket, Key=key)
        lines = resp["Body"].read().decode("utf-8").splitlines()
        header = lines[0].split(",")
        data_rows = lines[1:]
        
        row_count = len(data_rows)
        feb29_rows = [r for r in data_rows if r.startswith("2020,2,29,") or r.startswith("2020,02,29,")]
        
        file_inspection[site_id] = {
            "key": key,
            "size": size,
            "etag": etag,
            "metadata": meta,
            "rows": row_count,
            "feb29": len(feb29_rows)
        }
        print(f"\nSite {site_id} ({SITE_LOCATION_MAP[site_id]['name']}):")
        print(f"  Key:           {key}")
        print(f"  Size:          {size:,} bytes")
        print(f"  ETag:          {etag}")
        print(f"  Total Rows:    {row_count}")
        print(f"  Feb 29 Rows:   {len(feb29_rows)}")
        print(f"  SSE-KMS Key:   {head.get('SSEKMSKeyId')}")
        print(f"  Metadata:      {meta}")
        
        assert row_count == 8784, f"Expected 8784 rows for site {site_id}, got {row_count}"
        assert len(feb29_rows) == 24, f"Expected 24 Feb 29 rows for site {site_id}, got {len(feb29_rows)}"

        loc_key = SITE_LOCATION_MAP[site_id]["weather_location_key"]
        rdr = csv.reader(data_rows)
        for r in rdr:
            yr = int(r[0])
            mo = int(r[1])
            dy = int(r[2])
            hr = int(r[3])
            mn = int(r[4])
            
            # UTC timestamp string: YYYY-MM-DD HH:MM:00
            utc_ts_str = f"{yr:04d}-{mo:02d}-{dy:02d} {hr:02d}:{mn:02d}:00"
            
            # Parameters: GHI, DNI, DHI, Temperature, Wind Speed, Wind Direction, Pressure, Relative Humidity, Solar Zenith Angle, Clearsky GHI
            ghi = clean_float(r[5], min_val=0.0)
            dni = clean_float(r[6], min_val=0.0)
            dhi = clean_float(r[7], min_val=0.0)
            temp = clean_float(r[8], min_val=-60.0, max_val=65.0)
            ws = clean_float(r[9], min_val=0.0)
            press = clean_float(r[11], min_val=0.0)
            rh = clean_float(r[12], min_val=0.0, max_val=100.0)
            zenith = clean_float(r[13])
            clr_ghi = clean_float(r[14], min_val=0.0)

            staged_records.append([
                loc_key,
                0,  # placeholder, populated via Redshift CONVERT_TIMEZONE
                utc_ts_str,
                ghi if ghi is not None else "",
                dni if dni is not None else "",
                dhi if dhi is not None else "",
                temp if temp is not None else "",
                ws if ws is not None else "",
                rh if rh is not None else "",
                press if press is not None else "",
                zenith if zenith is not None else "",
                clr_ghi if clr_ghi is not None else "",
                "nsrdb"
            ])

    print("\n" + "=" * 80)
    print(f"STEP 1 COMPLETE: Total staged records parsed: {len(staged_records):,} (Expected: 35,136)")
    print("=" * 80)
    assert len(staged_records) == 35136, f"Expected 35136 staged records, got {len(staged_records)}"

    print("\n" + "=" * 80)
    print("STEP 2: CREATING ISOLATED REDSHIFT STAGING DATASET")
    print("=" * 80)

    # 1. Write staged CSV to S3 gold/staging/ (accessible by Redshift IAM role)
    staged_s3_key = "gold/staging/nsrdb_patches_2020/staged_nsrdb_2020.csv"
    staged_s3_uri = f"s3://{bucket}/{staged_s3_key}"
    print(f"Writing staged dataset to: {staged_s3_uri}")

    out_buf = io.StringIO()
    writer = csv.writer(out_buf)
    # Write header matching fact_weather_hourly exactly
    writer.writerow([
        "weather_location_key",
        "date_key",
        "event_timestamp_utc",
        "ghi_w_m2",
        "dni_w_m2",
        "dhi_w_m2",
        "air_temp_c",
        "wind_speed_m_s",
        "relative_humidity_pct",
        "surface_pressure_hpa",
        "solar_zenith_deg",
        "clearsky_ghi_w_m2",
        "source_system"
    ])
    for rec in staged_records:
        writer.writerow(rec)

    s3.put_object(
        Bucket=bucket,
        Key=staged_s3_key,
        Body=out_buf.getvalue().encode("utf-8"),
        ServerSideEncryption="aws:kms",
        SSEKMSKeyId=kms_key,
        Metadata={
            "record_count": str(len(staged_records)),
            "purpose": "disposable_staging_anti_join_validation",
            "year": "2020"
        }
    )
    print("Staged CSV written and encrypted successfully in S3.")

    # 2. Create isolated staging table in Redshift
    staging_table = f"{pub.schema}.staging_nsrdb_patches_2020"
    print(f"\nCreating isolated Redshift table: {staging_table}")
    
    pub.execute_query(f"DROP TABLE IF EXISTS {staging_table};", "Drop staging table")
    create_staging_sql = f"""
    CREATE TABLE {staging_table} (
        weather_location_key INT NOT NULL,
        date_key INT NOT NULL,
        event_timestamp_utc TIMESTAMP NOT NULL,
        ghi_w_m2 FLOAT,
        dni_w_m2 FLOAT,
        dhi_w_m2 FLOAT,
        air_temp_c FLOAT,
        wind_speed_m_s FLOAT,
        relative_humidity_pct FLOAT,
        surface_pressure_hpa FLOAT,
        solar_zenith_deg FLOAT,
        clearsky_ghi_w_m2 FLOAT,
        source_system VARCHAR(32) NOT NULL
    )
    DISTSTYLE KEY
    DISTKEY (weather_location_key)
    SORTKEY (date_key, event_timestamp_utc);
    """
    s, r = pub.execute_query(create_staging_sql, "Create staging table")
    assert s, f"Failed to create staging table: {r}"

    # 3. COPY into staging table
    print(f"Loading {staging_table} via Redshift COPY from S3...")
    copy_sql = f"""
    COPY {staging_table}
    FROM '{staged_s3_uri}'
    IAM_ROLE '{pub.iam_role}'
    CSV
    IGNOREHEADER 1
    TIMEFORMAT 'YYYY-MM-DD HH:MI:SS';
    """
    s, r = pub.execute_query(copy_sql, "COPY staged CSV into Redshift")
    assert s, f"COPY command failed: {r}"
    print("COPY completed successfully.")

    print("Deriving local date_key via Redshift native CONVERT_TIMEZONE...")
    update_datekey_sql = f"""
    UPDATE {staging_table}
    SET date_key = TO_CHAR(
        CASE 
            WHEN weather_location_key = 4 THEN CONVERT_TIMEZONE('Pacific/Honolulu', event_timestamp_utc)
            WHEN weather_location_key = 3 THEN CONVERT_TIMEZONE('America/Phoenix', event_timestamp_utc)
            ELSE CONVERT_TIMEZONE('America/Denver', event_timestamp_utc)
        END, 'YYYYMMDD')::INT;
    """
    s_up, r_up = pub.execute_query(update_datekey_sql, "Derive date_key via CONVERT_TIMEZONE")
    assert s_up, f"Failed to update date_key: {r_up}"
    print("date_key derived successfully across all 35,136 staged rows.")

    # 4. Validate isolated staging table properties
    s_cnt, r_cnt = pub.execute_query(f"SELECT COUNT(*) FROM {staging_table};", "Count staging rows")
    res = pub.redshift.get_statement_result(Id=r_cnt)
    staged_row_count = int(res["Records"][0][0]["longValue"])
    print(f"\n[Validation 2.1] Row count: {staged_row_count} (Expected: 35,136)")
    assert staged_row_count == 35136, f"Expected 35136, got {staged_row_count}"

    # Check composite business key duplicates
    dedup_sql = f"""
    SELECT weather_location_key, date_key, event_timestamp_utc, source_system, COUNT(*)
    FROM {staging_table}
    GROUP BY weather_location_key, date_key, event_timestamp_utc, source_system
    HAVING COUNT(*) > 1;
    """
    s_dup, r_dup = pub.execute_query(dedup_sql, "Check staging duplicates")
    res = pub.redshift.get_statement_result(Id=r_dup)
    dup_keys_count = len(res["Records"])
    print(f"[Validation 2.2] Duplicate composite business keys: {dup_keys_count} (Expected: 0)")
    assert dup_keys_count == 0, f"Found {dup_keys_count} duplicate keys in staging table"

    # Check weather location distribution
    loc_sql = f"""
    SELECT weather_location_key, COUNT(*), MIN(event_timestamp_utc), MAX(event_timestamp_utc)
    FROM {staging_table}
    GROUP BY weather_location_key
    ORDER BY weather_location_key;
    """
    s_loc, r_loc = pub.execute_query(loc_sql, "Check staging locations")
    res = pub.redshift.get_statement_result(Id=r_loc)
    print("[Validation 2.3] Weather location distribution:")
    for r in res["Records"]:
        k = r[0]["longValue"]
        c = r[1]["longValue"]
        mn = r[2]["stringValue"]
        mx = r[3]["stringValue"]
        print(f"  Location {k}: {c:,} rows | Range: {mn} to {mx}")
        assert c == 8784, f"Location {k} has {c} rows, expected 8784"

    # Check leap-day observations
    leap_sql = f"""
    SELECT weather_location_key, COUNT(*)
    FROM {staging_table}
    WHERE event_timestamp_utc >= '2020-02-29 00:00:00' AND event_timestamp_utc < '2020-03-01 00:00:00'
    GROUP BY weather_location_key
    ORDER BY weather_location_key;
    """
    s_lp, r_lp = pub.execute_query(leap_sql, "Check Feb 29 rows")
    res = pub.redshift.get_statement_result(Id=r_lp)
    total_feb29 = sum(r[1]["longValue"] for r in res["Records"])
    print(f"[Validation 2.4] Feb 29 leap-day observations: {total_feb29} (Expected: 96 across 4 locations)")
    assert total_feb29 == 96, f"Expected 96 Feb 29 rows, got {total_feb29}"

    print("\n" + "=" * 80)
    print("STEP 3: LIVE ANTI-JOIN PROOF AGAINST FACT_WEATHER_HOURLY")
    print("=" * 80)

    # 1. Matched existing rows
    matched_sql = f"""
    SELECT COUNT(*)
    FROM {staging_table} s
    JOIN {pub.schema}.fact_weather_hourly f
      ON s.weather_location_key = f.weather_location_key
     AND s.date_key = f.date_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND s.source_system = f.source_system;
    """
    s_m, r_m = pub.execute_query(matched_sql, "Count matched existing rows")
    res = pub.redshift.get_statement_result(Id=r_m)
    matched_count = int(res["Records"][0][0]["longValue"])
    print(f"[Proof 3.1] Matched existing overlapping rows: {matched_count:,} (Expected: 28,903)")
    assert matched_count == 28903, f"Expected 28903 matched rows, got {matched_count}"

    # 2. Missing rows (Anti-join)
    missing_sql = f"""
    SELECT COUNT(*)
    FROM {staging_table} s
    LEFT JOIN {pub.schema}.fact_weather_hourly f
      ON s.weather_location_key = f.weather_location_key
     AND s.date_key = f.date_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND s.source_system = f.source_system
    WHERE f.weather_location_key IS NULL;
    """
    s_mis, r_mis = pub.execute_query(missing_sql, "Count missing rows")
    res = pub.redshift.get_statement_result(Id=r_mis)
    missing_count = int(res["Records"][0][0]["longValue"])
    print(f"[Proof 3.2] Genuinely missing NSRDB rows (Anti-Join): {missing_count:,} (Expected: 6,233)")
    assert missing_count == 6233, f"CRITICAL DISCREPANCY! Expected 6233 missing rows, got {missing_count}"

    # 3. Duplicate missing keys
    dup_missing_sql = f"""
    SELECT s.weather_location_key, s.date_key, s.event_timestamp_utc, COUNT(*)
    FROM {staging_table} s
    LEFT JOIN {pub.schema}.fact_weather_hourly f
      ON s.weather_location_key = f.weather_location_key
     AND s.date_key = f.date_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND s.source_system = f.source_system
    WHERE f.weather_location_key IS NULL
    GROUP BY s.weather_location_key, s.date_key, s.event_timestamp_utc
    HAVING COUNT(*) > 1;
    """
    s_dm, r_dm = pub.execute_query(dup_missing_sql, "Check duplicate missing keys")
    res = pub.redshift.get_statement_result(Id=r_dm)
    dup_missing_count = len(res["Records"])
    print(f"[Proof 3.3] Duplicate missing keys: {dup_missing_count} (Expected: 0)")
    assert dup_missing_count == 0, f"Found duplicate missing keys: {dup_missing_count}"

    # 4. Measurement conflict check on overlapping rows
    conflict_sql = f"""
    SELECT COUNT(*)
    FROM {staging_table} s
    JOIN {pub.schema}.fact_weather_hourly f
      ON s.weather_location_key = f.weather_location_key
     AND s.date_key = f.date_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND s.source_system = f.source_system
    WHERE ABS(COALESCE(s.ghi_w_m2, -1) - COALESCE(f.ghi_w_m2, -1)) > 0.05
       OR ABS(COALESCE(s.air_temp_c, -999) - COALESCE(f.air_temp_c, -999)) > 0.05;
    """
    s_cf, r_cf = pub.execute_query(conflict_sql, "Check measurement conflicts")
    res = pub.redshift.get_statement_result(Id=r_cf)
    conflict_count = int(res["Records"][0][0]["longValue"])
    print(f"[Proof 3.4] Conflicting measurement values on existing rows: {conflict_count} (Expected: 0)")
    assert conflict_count == 0, f"Found {conflict_count} conflicting records on existing rows"

    # 5. Missing rows breakdown by location and date range
    breakdown_sql = f"""
    SELECT 
        s.weather_location_key,
        COUNT(*) AS missing_count,
        MIN(s.event_timestamp_utc) AS min_ts,
        MAX(s.event_timestamp_utc) AS max_ts
    FROM {staging_table} s
    LEFT JOIN {pub.schema}.fact_weather_hourly f
      ON s.weather_location_key = f.weather_location_key
     AND s.date_key = f.date_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND s.source_system = f.source_system
    WHERE f.weather_location_key IS NULL
    GROUP BY s.weather_location_key
    ORDER BY s.weather_location_key;
    """
    s_bk, r_bk = pub.execute_query(breakdown_sql, "Missing breakdown by location")
    res = pub.redshift.get_statement_result(Id=r_bk)
    print("\n[Proof 3.5] Genuinely missing rows breakdown by location:")
    for r in res["Records"]:
        k = r[0]["longValue"]
        c = r[1]["longValue"]
        mn = r[2]["stringValue"]
        mx = r[3]["stringValue"]
        print(f"  Location {k}: {c:,} missing | Range: {mn} to {mx}")

    print("\n" + "=" * 80)
    print("STEP 4: MUTATION PREPARATION — POPULATING ISOLATED DELTA TABLE")
    print("=" * 80)

    delta_table = f"{pub.schema}.delta_nsrdb_missing_2020"
    print(f"Creating isolated delta table: {delta_table}")
    pub.execute_query(f"DROP TABLE IF EXISTS {delta_table};", "Drop previous delta table")

    create_delta_sql = f"""
    CREATE TABLE {delta_table} (
        weather_location_key INT NOT NULL,
        date_key INT NOT NULL,
        event_timestamp_utc TIMESTAMP NOT NULL,
        ghi_w_m2 FLOAT,
        dni_w_m2 FLOAT,
        dhi_w_m2 FLOAT,
        air_temp_c FLOAT,
        wind_speed_m_s FLOAT,
        relative_humidity_pct FLOAT,
        surface_pressure_hpa FLOAT,
        solar_zenith_deg FLOAT,
        clearsky_ghi_w_m2 FLOAT,
        source_system VARCHAR(32) NOT NULL
    )
    DISTSTYLE KEY
    DISTKEY (weather_location_key)
    SORTKEY (date_key, event_timestamp_utc);
    """
    s, r = pub.execute_query(create_delta_sql, "Create delta table")
    assert s, f"Failed to create delta table: {r}"

    insert_delta_sql = f"""
    INSERT INTO {delta_table}
    SELECT s.*
    FROM {staging_table} s
    LEFT JOIN {pub.schema}.fact_weather_hourly f
      ON s.weather_location_key = f.weather_location_key
     AND s.date_key = f.date_key
     AND s.event_timestamp_utc = f.event_timestamp_utc
     AND s.source_system = f.source_system
    WHERE f.weather_location_key IS NULL;
    """
    s, r = pub.execute_query(insert_delta_sql, "Insert missing rows into delta table")
    assert s, f"Failed to insert into delta table: {r}"

    s_dcnt, r_dcnt = pub.execute_query(f"SELECT COUNT(*) FROM {delta_table};", "Count delta table rows")
    res = pub.redshift.get_statement_result(Id=r_dcnt)
    delta_rows = int(res["Records"][0][0]["longValue"])
    print(f"\n[Delta Validation 4.1] Delta table {delta_table} row count: {delta_rows:,} (Expected: 6,233)")
    assert delta_rows == 6233, f"Expected 6233 rows in delta table, got {delta_rows}"

    print(f"\n>>> ISOLATED DELTA TABLE READY: Exactly 6,233 confirmed missing rows staged. <<<")
    print(f">>> ZERO CANONICAL MUTATIONS APPLIED. FACT_WEATHER_HOURLY IS COMPLETELY UNTOUCHED. <<<")

if __name__ == "__main__":
    main()
