"""Phase 0 Baseline Audit Script.
Queries AWS STS, Redshift Serverless, S3 Delta table metadata, and counts without exposing credentials.
"""
import boto3
import json
import time

session = boto3.Session(region_name="us-east-1")
sts = session.client("sts")
caller = sts.get_caller_identity()
print(f"AWS Account: {caller['Account']}, User ARN: {caller['Arn']}")

redshift = session.client("redshift-data")
workgroup = "default-workgroup"
database = "dev"

sm = session.client("secretsmanager")
sec_list = sm.list_secrets(Filters=[{"Key": "name", "Values": ["solar-fleet/redshift-credentials"]}])
secret_arn = sec_list["SecretList"][0]["ARN"]

def run_query(sql: str):
    res = redshift.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
    qid = res["Id"]
    while True:
        desc = redshift.describe_statement(Id=qid)
        status = desc["Status"]
        if status == "FINISHED":
            break
        elif status in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Query failed: {desc.get('Error')}")
        time.sleep(1)
    
    records = []
    if desc.get("HasResultSet"):
        rows = redshift.get_statement_result(Id=qid)
        for r in rows["Records"]:
            record = [list(col.values())[0] if col else None for col in r]
            records.append(record)
    return records

print("\n--- REDSHIFT BASELINE COUNTS ---")
tables = [
    "dim_site", "dim_weather_location", "dim_source", "dim_date", "dim_equipment", "dim_system", "dim_geography",
    "fact_weather_hourly", "fact_generation_interval", "fact_plant_daily",
    "fact_energy_loss", "fact_equipment_performance", "fact_eia_state_monthly"
]
for t in tables:
    try:
        cnt = run_query(f"SELECT COUNT(*) FROM solar_analytics.{t};")[0][0]
        print(f"{t}: {cnt}")
    except Exception as e:
        print(f"{t}: ERROR {e}")

print("\n--- NASA POWER -999 IRRADIANCE CHECK ---")
res = run_query("""
    SELECT weather_location_key, count(*), min(ghi_w_m2), max(ghi_w_m2) 
    FROM solar_analytics.fact_weather_hourly 
    WHERE ghi_w_m2 < 0 
    GROUP BY weather_location_key 
    ORDER BY weather_location_key;
""")
print("Negative GHI records by location key:", res)

print("\n--- WEATHER DISTRIBUTION BY LOCATION KEY ---")
dist = run_query("""
    SELECT weather_location_key, count(*), min(event_timestamp_utc), max(event_timestamp_utc)
    FROM solar_analytics.fact_weather_hourly
    GROUP BY weather_location_key
    ORDER BY weather_location_key;
""")
print("Distribution by location key:", dist)
