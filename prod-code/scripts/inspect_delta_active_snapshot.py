import boto3
import json
import io
import pyarrow.parquet as pq

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

def get_active_delta_files(table_prefix):
    # list all json commits in _delta_log
    res = s3.list_objects_v2(Bucket=bucket, Prefix=f"{table_prefix}_delta_log/")
    commits = sorted([o['Key'] for o in res.get('Contents', []) if o['Key'].endswith('.json')])
    
    active_files = {} # path -> add_dict
    for c in commits:
        obj = s3.get_object(Bucket=bucket, Key=c)
        for line in obj['Body'].read().decode('utf-8').strip().split('\n'):
            action = json.loads(line)
            if 'add' in action:
                active_files[action['add']['path']] = action['add']
            elif 'remove' in action:
                active_files.pop(action['remove']['path'], None)
    return active_files

active_files = get_active_delta_files("silver/nasa_power_hourly/")
print(f"Active Delta files count in silver/nasa_power_hourly: {len(active_files)}")

total_active_rows = 0
maui_active_rows = 0
all_records = []

for path, meta in active_files.items():
    key = f"silver/nasa_power_hourly/{path}"
    obj = s3.get_object(Bucket=bucket, Key=key)
    table = pq.read_table(io.BytesIO(obj['Body'].read()))
    total_active_rows += table.num_rows
    cols = table.column_names
    for i in range(table.num_rows):
        rec = {c: table[c][i].as_py() for c in cols}
        all_records.append(rec)
        lat = rec.get('latitude')
        if lat is not None and abs(lat - 20.8841) < 0.01:
            maui_active_rows += 1

print(f"Total active rows in Delta snapshot: {total_active_rows}")
print(f"Total active Maui rows: {maui_active_rows}")

# Analyze the 552 Maui rows or active distribution
maui_records = [r for r in all_records if r.get('latitude') is not None and abs(r.get('latitude') - 20.8841) < 0.01]
print(f"Maui records found: {len(maui_records)}")

# Group by date or period or source_file
sources = {}
for r in maui_records:
    sf = r.get('source_file', 'unknown')
    sources[sf] = sources.get(sf, 0) + 1
print("Maui records by source_file:", sources)

# Check GHI values
null_ghi = sum(1 for r in maui_records if r.get('ghi_w_m2') is None)
valid_ghi = sum(1 for r in maui_records if r.get('ghi_w_m2') is not None)
print(f"Maui records with valid GHI: {valid_ghi}, with NULL GHI: {null_ghi}")

# Non-Maui locations in active snapshot
locations = {}
for r in all_records:
    coord = (round(r.get('latitude', 0), 2), round(r.get('longitude', 0), 2))
    locations[coord] = locations.get(coord, 0) + 1
print("All locations in active snapshot:", locations)
