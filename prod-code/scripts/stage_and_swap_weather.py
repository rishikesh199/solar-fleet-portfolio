"""Stage and transaction-safe atomic swap for fact_weather_hourly (Phase 1 Remediation).
1. Load cleaned Parquet snapshot into stg_fact_weather_hourly via COPY manifest.
2. Validate staging data: row count == 29,743, 0 negative GHI, 0 duplicates, 0 null keys.
3. Execute atomic transaction-safe swap (DELETE + INSERT) without TRUNCATE.
4. Verify serving table.
"""
import boto3
import json
import time

session = boto3.Session(region_name="us-east-1")
redshift = session.client("redshift-data")
workgroup = "default-workgroup"
database = "dev"
bucket = "solar-fleet-data-dev-dce2bda6"
run_id = "a2c22868-4d9d-4e88-93db-2bccc4f51093"

sm = session.client("secretsmanager")
sec_list = sm.list_secrets(Filters=[{"Key": "name", "Values": ["solar-fleet/redshift-credentials"]}])
secret_arn = sec_list["SecretList"][0]["ARN"]

iam = session.client("iam")
role_arn = iam.get_role(RoleName="solar-fleet-redshift-dev")["Role"]["Arn"]

def run_sql(sql: str, description: str = ""):
    if description:
        print(f"Executing: {description}")
    res = redshift.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
    qid = res["Id"]
    while True:
        desc = redshift.describe_statement(Id=qid)
        status = desc["Status"]
        if status == "FINISHED":
            break
        elif status in ("FAILED", "ABORTED"):
            raise RuntimeError(f"SQL failed ({description}): {desc.get('Error')}")
        time.sleep(1)
    
    records = []
    if desc.get("HasResultSet"):
        rows = redshift.get_statement_result(Id=qid)
        for r in rows["Records"]:
            record = [list(col.values())[0] if col else None for col in r]
            records.append(record)
    return records

# 1. Create or recreate staging table
run_sql("""
    DROP TABLE IF EXISTS solar_analytics.stg_fact_weather_hourly;
    CREATE TABLE solar_analytics.stg_fact_weather_hourly (
        weather_location_key INTEGER NOT NULL,
        date_key INTEGER NOT NULL,
        event_timestamp_utc TIMESTAMP WITHOUT TIME ZONE NOT NULL,
        ghi_w_m2 DOUBLE PRECISION,
        dni_w_m2 DOUBLE PRECISION,
        dhi_w_m2 DOUBLE PRECISION,
        air_temp_c DOUBLE PRECISION,
        wind_speed_m_s DOUBLE PRECISION,
        relative_humidity_pct DOUBLE PRECISION,
        surface_pressure_hpa DOUBLE PRECISION,
        solar_zenith_deg DOUBLE PRECISION,
        clearsky_ghi_w_m2 DOUBLE PRECISION,
        source_system VARCHAR(20) NOT NULL
    );
""", "Create staging table stg_fact_weather_hourly")

# 2. COPY from published Parquet manifest into staging
manifest_s3_url = f"s3://{bucket}/gold/published/fact_weather_hourly/run_{run_id}/manifest.json"
copy_sql = f"""
    COPY solar_analytics.stg_fact_weather_hourly
    FROM '{manifest_s3_url}'
    IAM_ROLE '{role_arn}'
    FORMAT AS PARQUET
    MANIFEST;
"""
run_sql(copy_sql, "COPY Parquet manifest into stg_fact_weather_hourly")

# 3. Validation Gate
cnt = run_sql("SELECT COUNT(*) FROM solar_analytics.stg_fact_weather_hourly;")[0][0]
print(f"Staging Row Count: {cnt}")
assert cnt == 29743, f"Expected 29743 rows, found {cnt}"

neg_ghi = run_sql("SELECT COUNT(*) FROM solar_analytics.stg_fact_weather_hourly WHERE ghi_w_m2 < 0;")[0][0]
print(f"Staging Negative GHI Count: {neg_ghi}")
assert neg_ghi == 0, f"Expected 0 negative GHI records, found {neg_ghi}"

null_ghi = run_sql("SELECT COUNT(*) FROM solar_analytics.stg_fact_weather_hourly WHERE ghi_w_m2 IS NULL;")[0][0]
print(f"Staging Null GHI Count: {null_ghi}")
assert null_ghi == 360, f"Expected 360 null GHI records, found {null_ghi}"

dups = run_sql("""
    SELECT count(*) FROM (
        SELECT weather_location_key, event_timestamp_utc, count(*) 
        FROM solar_analytics.stg_fact_weather_hourly 
        GROUP BY weather_location_key, event_timestamp_utc 
        HAVING count(*) > 1
    );
""")[0][0]
print(f"Staging Duplicate Keys: {dups}")
assert dups == 0, f"Expected 0 duplicates, found {dups}"

null_keys = run_sql("""
    SELECT count(*) FROM solar_analytics.stg_fact_weather_hourly
    WHERE weather_location_key IS NULL OR event_timestamp_utc IS NULL OR date_key IS NULL;
""")[0][0]
print(f"Staging Null Keys: {null_keys}")
assert null_keys == 0, f"Expected 0 null keys, found {null_keys}"

# 4. Atomic Transaction-Safe Swap (DELETE + INSERT, NEVER TRUNCATE)
swap_sql = """
    BEGIN TRANSACTION;
    DELETE FROM solar_analytics.fact_weather_hourly;
    INSERT INTO solar_analytics.fact_weather_hourly
    SELECT * FROM solar_analytics.stg_fact_weather_hourly;
    COMMIT;
"""
run_sql(swap_sql, "Atomic transaction-safe swap into serving table")

# 5. Verify Serving Table
final_cnt = run_sql("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly;")[0][0]
final_neg = run_sql("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly WHERE ghi_w_m2 < 0;")[0][0]
final_null = run_sql("SELECT COUNT(*) FROM solar_analytics.fact_weather_hourly WHERE ghi_w_m2 IS NULL;")[0][0]
final_locs = run_sql("""
    SELECT weather_location_key, count(*), min(ghi_w_m2), max(ghi_w_m2), count(CASE WHEN ghi_w_m2 IS NULL THEN 1 END) as null_ghi
    FROM solar_analytics.fact_weather_hourly
    GROUP BY weather_location_key
    ORDER BY weather_location_key;
""")

print("\n--- SERVING TABLE VERIFICATION ---")
print(f"Final Serving Row Count: {final_cnt}")
print(f"Final Negative GHI Count: {final_neg}")
print(f"Final Null GHI Count: {final_null}")
print("Final Location Breakdown:")
for row in final_locs:
    print(f"  Key {row[0]}: {row[1]} rows, Min GHI: {row[2]}, Max GHI: {row[3]}, Null GHI: {row[4]}")

# Clean up staging table
run_sql("DROP TABLE IF EXISTS solar_analytics.stg_fact_weather_hourly;", "Cleanup staging table")
print("\nWeather staging and atomic swap completed successfully!")
