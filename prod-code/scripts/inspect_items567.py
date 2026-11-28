import boto3
import time
import sys

sys.stdout.reconfigure(line_buffering=True)

redshift_client = boto3.client('redshift-data', region_name='us-east-1')
s3 = boto3.client('s3', region_name='us-east-1')

BUCKET = "solar-fleet-data-dev-dce2bda6"
WORKGROUP = "default-workgroup"
DATABASE = "dev"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
RUN_ID = "979928b4-0e51-4dad-ab29-c774ac38527e"


def query_redshift(sql: str, desc: str = ""):
    resp = redshift_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        status_resp = redshift_client.describe_statement(Id=stmt_id)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
        
    if status != "FINISHED":
        err = status_resp.get("Error", "Unknown error")
        print(f"FAILED: {desc} -> {err}")
        return None
        
    if not status_resp.get("HasResultSet"):
        return []
        
    res = redshift_client.get_statement_result(Id=stmt_id)
    cols = [c["name"] for c in res["ColumnMetadata"]]
    rows = []
    for r in res.get("Records", []):
        row_vals = []
        for cell in r:
            val = cell.get("stringValue", cell.get("longValue", cell.get("doubleValue", cell.get("booleanValue", None))))
            if val is None and cell.get("isNull"):
                val = None
            row_vals.append(val)
        rows.append(dict(zip(cols, row_vals)))
    return rows


print("=" * 80)
print(f"ITEM 5: GOLD S3 (Run {RUN_ID}) vs REDSHIFT ROW COUNT RECONCILIATION")
print("=" * 80)

tables = [
    # Dimensions
    ("dim_date", "dimensions/dim_date"),
    ("dim_site", "dimensions/dim_site"),
    ("dim_system", "dimensions/dim_system"),
    ("dim_equipment", "dimensions/dim_equipment"),
    ("dim_source", "dimensions/dim_source"),
    ("dim_geography", "dimensions/dim_geography"),
    ("dim_weather_location", "dimensions/dim_weather_location"),
    # Facts
    ("fact_generation_interval", "facts/fact_generation_interval"),
    ("fact_weather_hourly", "facts/fact_weather_hourly"),
    ("fact_plant_daily", "facts/fact_plant_daily"),
    ("fact_energy_loss", "facts/fact_energy_loss"),
    ("fact_equipment_performance", "facts/fact_equipment_performance"),
]

import pyarrow.parquet as pq
import io

print(f"{'Table Name':<30} | {'S3 Parquet Count':<18} | {'Redshift Count':<15} | {'Diff':<8} | {'Match?'}")
print("-" * 85)

for tbl, subpath in tables:
    # 1. Count rows in S3 for published run
    prefix = f"gold/published/{tbl}/run_{RUN_ID}/data/"
    objs = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
    s3_count = 0
    for o in objs.get("Contents", []):
        if o["Key"].endswith(".parquet"):
            buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read())
            t = pq.read_table(buf)
            s3_count += t.num_rows

    # 2. Count rows in Redshift
    rs_res = query_redshift(f"SELECT COUNT(*) as cnt FROM solar_analytics.{tbl};", f"Count {tbl}")
    rs_count = rs_res[0]["cnt"] if rs_res else "ERROR"

    diff = (rs_count - s3_count) if isinstance(rs_count, int) else "N/A"
    match = "PASS" if diff == 0 else "FAIL"
    print(f"{tbl:<30} | {s3_count:<18} | {rs_count:<15} | {str(diff):<8} | {match}")

# Analytical Views Row Counts
print("\n--- Analytical Views Counts ---")
views = [
    "v_fleet_daily_summary",
    "v_plant_performance_ranking",
    "v_energy_loss_analysis",
    "v_equipment_health",
    "v_weather_generation_correlation"
]
for v in views:
    res = query_redshift(f"SELECT COUNT(*) as cnt FROM solar_analytics.{v};", f"Count {v}")
    cnt = res[0]["cnt"] if res else "ERROR"
    print(f"View {v:<35}: {cnt} rows")

print("\n" + "=" * 80)
print("ITEM 6: CURRENT REDSHIFT dim_date COUNT CONFIRMATION")
print("=" * 80)
res_dim_date = query_redshift("""
SELECT COUNT(*) as total_rows,
       MIN(date_key) as min_date_key,
       MAX(date_key) as max_date_key,
       MIN(calendar_date) as min_cal_date,
       MAX(calendar_date) as max_cal_date
FROM solar_analytics.dim_date;
""", "dim_date stats")
print("dim_date stats:", res_dim_date)

print("\n" + "=" * 80)
print("ITEM 7: READ-ONLY QUERIES FOR MAUI BUSINESS METRICS & COVERAGE")
print("=" * 80)

print("\n--- 7a. Maui Local Dates, Generation, PR, Availability, Operating Hours ---")
q_maui = """
SELECT p.date_key,
       d.calendar_date,
       p.site_key,
       p.daily_generation_kwh,
       p.expected_generation_kwh,
       p.performance_ratio,
       p.capacity_factor,
       p.specific_yield_kwh_kwp,
       p.availability_pct,
       p.daylight_hours,
       p.avg_irradiance_w_m2,
       p.peak_sun_hours
FROM solar_analytics.fact_plant_daily p
JOIN solar_analytics.dim_date d ON p.date_key = d.date_key
WHERE p.site_key = 4 OR p.site_key = -1
ORDER BY p.date_key DESC
LIMIT 10;
"""
res_maui = query_redshift(q_maui, "Maui daily metrics")
for r in res_maui or []:
    print(" ", r)

print("\n--- 7b. Maui Fact Generation Interval (POA Irradiance Nullness & Timestamp Duplicates) ---")
q_gen = """
SELECT COUNT(*) as total_maui_intervals,
       COUNT(poa_irradiance_w_m2) as non_null_poa_count,
       SUM(CASE WHEN poa_irradiance_w_m2 IS NULL THEN 1 ELSE 0 END) as null_poa_count,
       COUNT(DISTINCT event_timestamp_utc) as distinct_timestamps,
       MIN(event_timestamp_utc) as min_ts,
       MAX(event_timestamp_utc) as max_ts
FROM solar_analytics.fact_generation_interval
WHERE site_key = 4;
"""
res_gen = query_redshift(q_gen, "Maui generation interval stats")
print("Maui generation interval stats:", res_gen)

print("\n--- 7c. Daily Telemetry Coverage vs Availability Grain (Interval count per date_key) ---")
q_grain = """
SELECT date_key,
       COUNT(*) as interval_count,
       SUM(CASE WHEN ac_power_kw > 0 THEN 1 ELSE 0 END) as generating_intervals,
       SUM(CASE WHEN poa_irradiance_w_m2 IS NULL THEN 1 ELSE 0 END) as null_poa_intervals
FROM solar_analytics.fact_generation_interval
WHERE site_key = 4
GROUP BY date_key
ORDER BY date_key;
"""
res_grain = query_redshift(q_grain, "Maui grain intervals")
for r in res_grain or []:
    cov_pct = (r['interval_count'] / 96.0) * 100.0
    print(f"  DateKey {r['date_key']}: intervals={r['interval_count']} ({cov_pct:.1f}% telemetry coverage), generating={r['generating_intervals']}, null_poa={r['null_poa_intervals']}")

print("\n--- 7d. Energy Loss Classification for Maui ---")
q_loss = """
SELECT date_key,
       site_key,
       actual_energy_kwh,
       expected_energy_kwh,
       energy_loss_kwh,
       loss_percentage,
       loss_classification
FROM solar_analytics.fact_energy_loss
WHERE site_key = 4
ORDER BY date_key DESC
LIMIT 10;
"""
res_loss = query_redshift(q_loss, "Maui energy loss")
for r in res_loss or []:
    print(" ", r)

print("\n--- 7e. Equipment Health & Operating Hours (v_equipment_health) ---")
q_equip = """
SELECT calendar_date,
       site_name,
       operating_hours,
       availability_pct,
       performance_ratio,
       inverter_health_status
FROM solar_analytics.v_equipment_health
WHERE site_name LIKE '%Maui%' OR site_name LIKE '%Site 4%' OR operating_hours IS NOT NULL
ORDER BY calendar_date DESC
LIMIT 10;
"""
res_equip = query_redshift(q_equip, "Equipment health")
for r in res_equip or []:
    print(" ", r)
