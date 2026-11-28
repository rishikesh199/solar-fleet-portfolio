"""Stage, validate, and atomically swap fact_weather_hourly in Amazon Redshift."""
import boto3
import time
import sys

WORKGROUP = "default-workgroup"
DATABASE = "dev"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
IAM_ROLE = "arn:aws:iam::458563125213:role/solar-fleet-redshift-dev"
S3_DATA_PATH = "s3://solar-fleet-data-dev-dce2bda6/gold/published/fact_weather_hourly/latest/data/"

client = boto3.client("redshift-data", region_name="us-east-1")


def run_sql(sql: str, desc: str = ""):
    print(f"\n[Executing] {desc or sql[:60]}...")
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    qid = resp["Id"]
    while True:
        status_resp = client.describe_statement(Id=qid)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)

    if status != "FINISHED":
        err = status_resp.get("Error")
        print(f"FAILED: {err}")
        raise RuntimeError(f"Redshift statement failed: {err}")

    if status_resp.get("HasResultSet"):
        res = client.get_statement_result(Id=qid)
        records = []
        for r in res["Records"]:
            records.append([col.get("stringValue") or col.get("longValue") or col.get("doubleValue") or col.get("isNullValue") for col in r])
        return records
    return []


def main():
    print("=== Step 1: Prepare Staging Table ===")
    run_sql("DROP TABLE IF EXISTS solar_analytics.stg_fact_weather_hourly;", "Drop old staging table")
    run_sql("CREATE TABLE solar_analytics.stg_fact_weather_hourly (LIKE solar_analytics.fact_weather_hourly);", "Create fresh staging table")

    print("\n=== Step 2: COPY from published S3 Parquet ===")
    copy_sql = f"""
    COPY solar_analytics.stg_fact_weather_hourly
    FROM '{S3_DATA_PATH}'
    IAM_ROLE '{IAM_ROLE}'
    FORMAT AS PARQUET;
    """
    run_sql(copy_sql, "COPY parquet to staging")

    print("\n=== Step 3: Validate Staging Counts and Distribution ===")
    count_res = run_sql("SELECT COUNT(*) FROM solar_analytics.stg_fact_weather_hourly;", "Staging total count")
    total_stg_rows = count_res[0][0]
    print(f"Staging Total Rows: {total_stg_rows}")

    dist_res = run_sql("""
    SELECT
        weather_location_key,
        source_system,
        COUNT(*) AS row_cnt,
        MIN(event_timestamp_utc) AS min_ts,
        MAX(event_timestamp_utc) AS max_ts
    FROM solar_analytics.stg_fact_weather_hourly
    GROUP BY weather_location_key, source_system
    ORDER BY weather_location_key, source_system;
    """, "Staging distribution by location and source")

    print(f"{'Location Key':<15} {'Source System':<15} {'Rows':<10} {'Min UTC':<25} {'Max UTC':<25}")
    print("-" * 90)
    for row in dist_res:
        print(f"{row[0]!s:<15} {row[1]!s:<15} {row[2]!s:<10} {row[3]!s:<25} {row[4]!s:<25}")

    # Gated Validation Checks
    if total_stg_rows == 0:
        raise ValueError("FATAL: Staging table has 0 rows. Aborting swap.")

    keys_present = set(r[0] for r in dist_res)
    expected_keys = {1, 2, 3, 4}
    if not expected_keys.issubset(keys_present):
        raise ValueError(f"FATAL: Missing expected keys! Present: {keys_present}, Expected: {expected_keys}")

    sources_present = set(r[1] for r in dist_res)
    if "nsrdb" not in sources_present or "nasa_power" not in sources_present:
        raise ValueError(f"FATAL: Missing source lineage! Present: {sources_present}")

    print("\n=== Validation Passed! Executing Controlled Atomic Swap ===")
    swap_sql = """
    BEGIN;
    TRUNCATE TABLE solar_analytics.fact_weather_hourly;
    INSERT INTO solar_analytics.fact_weather_hourly
    SELECT * FROM solar_analytics.stg_fact_weather_hourly;
    COMMIT;
    """
    run_sql(swap_sql, "Atomic swap into serving table")

    print("\n=== Step 4: Validate Live Serving Table ===")
    serving_cnt = run_sql("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly;", "Serving total count")
    print(f"Serving Table Total Rows: {serving_cnt[0][0]}")

    serving_dist = run_sql("""
    SELECT
        weather_location_key,
        source_system,
        COUNT(*) AS row_cnt
    FROM solar_analytics.fact_weather_hourly
    GROUP BY weather_location_key, source_system
    ORDER BY weather_location_key;
    """, "Serving distribution")
    for r in serving_dist:
        print(f"Location {r[0]} ({r[1]}): {r[2]} rows")

    print("\n=== Step 5: Validate Weather vs Generation Analytical View ===")
    view_res = run_sql("""
    SELECT
        calendar_date,
        site_id,
        site_name,
        daily_generation_kwh,
        performance_ratio,
        avg_ghi_w_m2,
        avg_air_temp_c
    FROM solar_analytics.v_weather_generation_correlation
    ORDER BY calendar_date
    LIMIT 5;
    """, "View sample records")
    print(f"{'Date':<12} {'Site ID':<8} {'Site Name':<25} {'Gen (kWh)':<12} {'PR':<8} {'GHI':<10} {'Temp (C)':<10}")
    print("-" * 85)
    for r in view_res:
        print(f"{r[0]!s:<12} {r[1]!s:<8} {r[2]!s:<25} {r[3]!s:<12} {r[4]!s:<8} {r[5]!s:<10} {r[6]!s:<10}")

    print("\nSUCCESS: All staging, swap, and verification checks completed successfully!")


if __name__ == "__main__":
    main()
