"""Inspect PVDAQ source data, energy semantics, units, and cadence."""
import boto3
import io
import json
import pyarrow.parquet as pq

s3 = boto3.client("s3", region_name="us-east-1")
bucket = "solar-fleet-data-dev-dce2bda6"

print("--- 1. INSPECT BRONZE PVDAQ ---")
res = s3.list_objects_v2(Bucket=bucket, Prefix="bronze/pvdaq/")
b_files = [c["Key"] for c in res.get("Contents", []) if c["Key"].endswith(".parquet")]
for f in b_files:
    f_obj = s3.get_object(Bucket=bucket, Key=f)
    table = pq.read_table(io.BytesIO(f_obj["Body"].read()))
    cols = ["measured_on", "meter_ac_output__kwatts__meter_150161", "raw_ac_power", "raw_energy", "irradiance", "ambient_temp", "module_temp"]
    available = [col for col in cols if col in table.column_names]
    sub = table.select(available)
    data = sub.to_pylist()
    print(f"File {f}: {len(data)} rows")
    for r in data[:5]:
        print("  ", r)

print("\n--- 2. INSPECT SILVER PV_MEASUREMENTS ---")
res_s = s3.list_objects_v2(Bucket=bucket, Prefix="silver/pv_measurements/")
s_files = [c["Key"] for c in res_s.get("Contents", []) if c["Key"].endswith(".parquet")]
for f in s_files:
    f_obj = s3.get_object(Bucket=bucket, Key=f)
    table = pq.read_table(io.BytesIO(f_obj["Body"].read()))
    data = table.to_pylist()
    print(f"Silver File {f}: {len(data)} rows")
    if data:
        print("  Columns:", table.column_names)
        for r in data[:3]:
            print("  ", {k: r[k] for k in ["site_id", "equipment_id", "event_timestamp_utc", "ac_power_kw", "energy_kwh", "poa_irradiance_w_m2", "data_quality_flag"] if k in r})

print("\n--- 3. INSPECT REDSHIFT FACT_GENERATION_INTERVAL ---")
sm = boto3.client("secretsmanager", region_name="us-east-1")
sec_list = sm.list_secrets(Filters=[{"Key": "name", "Values": ["solar-fleet/redshift-credentials"]}])
secret_arn = sec_list["SecretList"][0]["ARN"]

redshift = boto3.client("redshift-data", region_name="us-east-1")
def run_query(sql):
    res = redshift.execute_statement(WorkgroupName="default-workgroup", Database="dev", SecretArn=secret_arn, Sql=sql)
    qid = res["Id"]
    import time
    while True:
        desc = redshift.describe_statement(Id=qid)
        if desc["Status"] == "FINISHED":
            break
        elif desc["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(desc.get("Error"))
        time.sleep(1)
    if desc.get("HasResultSet"):
        rows = redshift.get_statement_result(Id=qid)
        return [[list(col.values())[0] if col else None for col in r] for r in rows["Records"]]
    return []

rows = run_query("""
    SELECT event_timestamp_utc, ac_power_kw, dc_power_kw, energy_kwh, poa_irradiance, ambient_temp, module_temp, inverter_efficiency
    FROM solar_analytics.fact_generation_interval
    ORDER BY event_timestamp_utc
    LIMIT 10;
""")
print("Redshift fact_generation_interval first 10 rows:")
for r in rows:
    print(" ", r)

stats = run_query("""
    SELECT 
        count(*),
        min(event_timestamp_utc),
        max(event_timestamp_utc),
        min(ac_power_kw),
        max(ac_power_kw),
        avg(ac_power_kw),
        sum(energy_kwh),
        count(ac_power_kw),
        count(dc_power_kw),
        count(poa_irradiance),
        count(energy_kwh)
    FROM solar_analytics.fact_generation_interval;
""")
print("\nRedshift fact_generation_interval stats:")
print(" ", stats[0])

daily_cadence = run_query("""
    SELECT date_key, count(*), min(event_timestamp_utc), max(event_timestamp_utc), sum(energy_kwh)
    FROM solar_analytics.fact_generation_interval
    GROUP BY date_key
    ORDER BY date_key;
""")
print(f"\nRedshift daily intervals count ({len(daily_cadence)} days):")
for d in daily_cadence:
    print(f"  Date {d[0]}: {d[1]} intervals, energy_kwh sum: {d[4]}")
