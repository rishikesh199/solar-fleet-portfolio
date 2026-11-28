"""Verify lineage bridge records for date_key=20230615."""
import os
import boto3
import pyarrow.parquet as pq

BUCKET = "solar-fleet-data-prod-213d3bb7"
s3 = boto3.client("s3", region_name="us-east-1")

res = s3.list_objects_v2(Bucket=BUCKET, Prefix="gold/lineage/bridge/date_key=20230615/")
contents = res.get("Contents", [])

temp_dir = "temp_lineage"
os.makedirs(temp_dir, exist_ok=True)
for o in contents:
    if o["Key"].endswith(".parquet"):
        fname = o["Key"].split("/")[-1]
        s3.download_file(BUCKET, o["Key"], os.path.join(temp_dir, fname))

table = pq.read_table(temp_dir)
roles = table.column("component_role").to_pylist()
role_counts = {r: roles.count(r) for r in set(roles)}

print(f"Total Lineage Records for 20230615: {len(table)}")
print(f"Role breakdown: {role_counts}")

energy_entries = [v for v in table.column("contribution_value").to_pylist() if v is not None]
print(f"Contributing energy observations: {len(energy_entries)}")
print(f"Sum of contributing energy: {sum(energy_entries):.6f} kWh")

# Check PR constraint entry
for row in table.to_pylist():
    if row.get("component_role") == "POA_IRRADIANCE_INPUT":
        print(f"\nPR Constraint Record:")
        print(f"  metric_name: {row.get('metric_name')}")
        print(f"  metric_value: {row.get('metric_value')}")
        print(f"  source_record_hash: {row.get('source_record_hash')}")
        print(f"  is_measurement_available: {row.get('is_measurement_available')}")
        print(f"  aggregation_metadata: {row.get('aggregation_metadata')}")
