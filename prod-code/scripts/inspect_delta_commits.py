import boto3
import json

s3 = boto3.client("s3", region_name="us-east-1")
bucket = "solar-fleet-data-dev-dce2bda6"

def inspect_table(table_path):
    print(f"\n=== Table: {table_path} ===")
    res = s3.list_objects_v2(Bucket=bucket, Prefix=f"{table_path}/_delta_log/")
    commits = sorted([o["Key"] for o in res.get("Contents", []) if o["Key"].endswith(".json")])
    for c in commits:
        obj = s3.get_object(Bucket=bucket, Key=c)
        lines = obj["Body"].read().decode("utf-8").splitlines()
        total_records = 0
        added_files = 0
        removed_files = 0
        commit_info = {}
        for l in lines:
            if not l.strip(): continue
            d = json.loads(l)
            if "add" in d:
                added_files += 1
                st = json.loads(d["add"].get("stats", "{}"))
                total_records += st.get("numRecords", 0)
            elif "remove" in d:
                removed_files += 1
            elif "commitInfo" in d:
                commit_info = d["commitInfo"]
        op = commit_info.get("operation", "UNKNOWN")
        metrics = commit_info.get("operationMetrics", {})
        fname = c.split("/")[-1]
        print(f"  {fname}: {op}, added={added_files}, removed={removed_files}, added_records={total_records:,}, metrics={metrics}")

for t in [
    "silver/pv_measurements",
    "silver/nsrdb_hourly",
    "silver/nasa_power_hourly",
    "gold/facts/fact_generation_interval",
    "gold/facts/fact_weather_hourly"
]:
    inspect_table(t)
