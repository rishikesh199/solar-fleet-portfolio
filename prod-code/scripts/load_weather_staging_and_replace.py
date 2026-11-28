import boto3
import time
import sys

sys.stdout.reconfigure(line_buffering=True)

redshift_client = boto3.client('redshift-data', region_name='us-east-1')
WORKGROUP = "default-workgroup"
DATABASE = "dev"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
S3_STAGE_PATH = "s3://solar-fleet-data-dev-dce2bda6/gold/published/fact_weather_hourly/latest/data/"


def execute_sql(sql: str, desc: str = ""):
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
        time.sleep(0.5)
        
    if status != "FINISHED":
        err = status_resp.get("Error", "Unknown error")
        print(f"FAILED: {desc} -> {err}\nSQL:\n{sql}")
        raise RuntimeError(f"Statement failed: {err}")
        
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
print("CONTROLLED REDSHIFT STAGING LOAD AND ATOMIC REPLACEMENT")
print("=" * 80)

# Step 1: Create Staging Table
print("\n[Step 1] Creating staging table stg_fact_weather_hourly...")
execute_sql("CREATE TABLE IF NOT EXISTS solar_analytics.stg_fact_weather_hourly (LIKE solar_analytics.fact_weather_hourly);", "Create staging")
execute_sql("TRUNCATE TABLE solar_analytics.stg_fact_weather_hourly;", "Truncate staging")

# Step 2: COPY into Staging Table from published Parquet snapshot
print(f"\n[Step 2] COPY into stg_fact_weather_hourly from {S3_STAGE_PATH}...")
copy_sql = f"COPY solar_analytics.stg_fact_weather_hourly FROM '{S3_STAGE_PATH}' IAM_ROLE default FORMAT AS PARQUET;"
execute_sql(copy_sql, "COPY to staging")

# Step 3: Validate Staging Table
print("\n[Step 3] Validating staging table row counts and location distribution...")
cnt_res = execute_sql("SELECT COUNT(*) as cnt FROM solar_analytics.stg_fact_weather_hourly;", "Count staging")
stg_count = cnt_res[0]["cnt"]
print(f"  Staging Total Rows: {stg_count}")

dist_res = execute_sql("""
SELECT weather_location_key,
       COUNT(*) as row_count,
       COUNT(DISTINCT event_timestamp_utc) as distinct_timestamps,
       COUNT(ghi_w_m2) as non_null_ghi,
       MIN(event_timestamp_utc) as min_ts,
       MAX(event_timestamp_utc) as max_ts
FROM solar_analytics.stg_fact_weather_hourly
GROUP BY weather_location_key
ORDER BY weather_location_key;
""", "Staging distribution")
print("  Staging Location Distribution:")
for r in dist_res:
    print("   ", r)

if stg_count != 9600:
    raise ValueError(f"Staging count {stg_count} does not match expected 9600!")
if len(dist_res) != 4:
    raise ValueError(f"Expected 4 distinct weather locations in staging, found {len(dist_res)}!")

# Step 4: Controlled Atomic Replacement via Transaction
print("\n[Step 4] Validation PASSED. Executing atomic replacement transaction...")
trans_sql = """
BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_weather_hourly;
INSERT INTO solar_analytics.fact_weather_hourly
SELECT * FROM solar_analytics.stg_fact_weather_hourly;
COMMIT;
"""
execute_sql(trans_sql, "Atomic replacement transaction")
print("  Atomic replacement committed successfully.")

# Step 5: Clean up Staging Table
print("\n[Step 5] Dropping staging table...")
execute_sql("DROP TABLE solar_analytics.stg_fact_weather_hourly;", "Drop staging table")
print("  Staging table cleaned up.")

print("\n" + "=" * 80)
print("POST-REPLACEMENT FINAL REDSHIFT VALIDATION")
print("=" * 80)

# Final check on serving table
print("\n--- Serving Table fact_weather_hourly Final Status ---")
final_dist = execute_sql("""
SELECT w.weather_location_key,
       l.location_id,
       l.latitude,
       l.longitude,
       l.timezone_name,
       COUNT(*) as row_count,
       COUNT(DISTINCT w.event_timestamp_utc) as distinct_ts,
       COUNT(w.ghi_w_m2) as non_null_ghi,
       MIN(w.event_timestamp_utc) as min_ts,
       MAX(w.event_timestamp_utc) as max_ts
FROM solar_analytics.fact_weather_hourly w
JOIN solar_analytics.dim_weather_location l ON w.weather_location_key = l.weather_location_key
GROUP BY w.weather_location_key, l.location_id, l.latitude, l.longitude, l.timezone_name
ORDER BY w.weather_location_key;
""", "Final serving table distribution")
for r in final_dist:
    print(" ", r)

# Final check on v_weather_generation_correlation view
print("\n--- Analytical View v_weather_generation_correlation Sample Rows ---")
view_res = execute_sql("""
SELECT calendar_date,
       site_id,
       site_name,
       daily_generation_kwh,
       performance_ratio,
       avg_irradiance_w_m2,
       avg_ghi_w_m2,
       avg_air_temp_c,
       avg_wind_speed_m_s
FROM solar_analytics.v_weather_generation_correlation
ORDER BY calendar_date
LIMIT 10;
""", "Correlation view sample")
for r in view_res:
    print(" ", r)
