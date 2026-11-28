"""Inspect exact Parquet schemas from S3 and generate matching Redshift DDL."""
import boto3
import pyarrow.parquet as pq

BUCKET = "solar-fleet-data-prod-213d3bb7"
s3 = boto3.client("s3", region_name="us-east-1")

tables = [
    "dim_date",
    "dim_site",
    "dim_equipment",
    "dim_source",
    "dim_geography",
    "dim_system",
    "dim_weather_location",
    "bridge_site_weather_location",
    "fact_plant_daily",
    "fact_energy_loss",
    "fact_equipment_performance",
    "fact_weather_hourly",
    "fact_generation_interval"
]

type_map = {
    "string": "VARCHAR(255)",
    "double": "FLOAT",
    "float": "FLOAT",
    "int32": "INT",
    "int64": "BIGINT",
    "bool": "BOOLEAN",
    "timestamp[ns]": "TIMESTAMP",
    "timestamp[us]": "TIMESTAMP",
    "timestamp[ms]": "TIMESTAMP",
    "date32[day]": "DATE",
}

print("=== Generating Aligned Redshift DDL from Published Parquet Schemas ===")

table_ddls = {}
for t in tables:
    prefix = f"gold/published/{t}/latest/data/"
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
    contents = resp.get("Contents", [])
    parquet_objs = [o for o in contents if o["Key"].endswith(".parquet")]
    if not parquet_objs:
        print(f"WARNING: No parquet found for {t}")
        continue
    sample_key = parquet_objs[0]["Key"]
    s3.download_file(BUCKET, sample_key, f"temp_{t}.parquet")
    schema = pq.read_schema(f"temp_{t}.parquet")
    
    cols = []
    for f in schema:
        t_str = str(f.type)
        rs_type = type_map.get(t_str, "VARCHAR(255)")
        # Special column sizing adjustments
        if f.name == "record_hash" or f.name.endswith("_hash"):
            rs_type = "VARCHAR(64)"
        elif f.name == "state" or f.name == "state_code":
            rs_type = "VARCHAR(10)"
        elif f.name == "calendar_date":
            rs_type = "VARCHAR(20)"
        elif f.name == "description" or f.name == "aggregation_metadata":
            rs_type = "VARCHAR(500)"
        cols.append(f"    {f.name} {rs_type}")
        
    ddl = f"CREATE TABLE IF NOT EXISTS solar_analytics.{t} (\n" + ",\n".join(cols) + "\n);"
    table_ddls[t] = ddl
    print(f"\n-- {t} ({len(cols)} columns)")
    print(ddl)

import json
with open("scripts/aligned_redshift_ddl.json", "w") as f:
    json.dump(table_ddls, f, indent=2)
