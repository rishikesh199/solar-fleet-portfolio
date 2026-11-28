import boto3
import json

s3 = boto3.client('s3', region_name='us-east-1')
BUCKET = "solar-fleet-data-dev-dce2bda6"

# List all objects in raw/nasa_power/
resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="raw/nasa_power/")
print("=== S3 RAW NASA POWER OBJECTS ===")
for obj in resp.get('Contents', []):
    print(f"Key: {obj['Key']}, Size: {obj['Size']} bytes, LastModified: {obj['LastModified'].isoformat()}")

# Inspect the two payloads: original LST and new _utc.json
lst_key = "raw/nasa_power/year=2018/month=12/day=15/nasa_power_2105_20181215_20190103.json"
utc_key = "raw/nasa_power/year=2018/month=12/day=15/nasa_power_2105_20181215_20190103_utc.json"

for k, label in [(lst_key, "ORIGINAL LST PAYLOAD"), (utc_key, "NEW UTC PAYLOAD")]:
    try:
        data = json.loads(s3.get_object(Bucket=BUCKET, Key=k)['Body'].read().decode('utf-8'))
        header = data.get('header', {})
        params = data.get('parameters', {})
        features = data.get('features', [])
        props = features[0].get('properties', {}) if features else {}
        param_data = props.get('parameter', {})
        
        print(f"\n--- {label} ({k}) ---")
        print(f"Header: {header}")
        print(f"Parameters in header: {list(params.keys())}")
        for p in ['ALLSKY_SFC_SW_DWN', 'T2M']:
            if p in params:
                print(f"  Param {p}: {params[p]}")
        
        # Check timestamps sample and count
        sw_dwn = param_data.get('ALLSKY_SFC_SW_DWN', {})
        ts_keys = sorted(sw_dwn.keys())
        print(f"Total timestamp entries: {len(ts_keys)}")
        if ts_keys:
            print(f"First 3 timestamps: {ts_keys[:3]}")
            print(f"Last 3 timestamps: {ts_keys[-3:]}")
            print(f"Sample values: {[sw_dwn[t] for t in ts_keys[:3]]}")
    except Exception as e:
        print(f"Error inspecting {k}: {e}")

# Check Bronze delta table for duplicate records or distinct source files
print("\n=== BRONZE NASA POWER INSPECTION ===")
# Inspect Bronze NASA parquet files via boto3 or pyarrow
import pyarrow.parquet as pq
import io

bronze_objs = s3.list_objects_v2(Bucket=BUCKET, Prefix="bronze/nasa_power/")
print(f"Bronze objects count: {len(bronze_objs.get('Contents', []))}")
total_rows = 0
source_files = set()
record_hashes = set()
duplicates = 0

for obj in bronze_objs.get('Contents', []):
    if obj['Key'].endswith('.parquet'):
        buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=obj['Key'])['Body'].read())
        table = pq.read_table(buf)
        total_rows += table.num_rows
        if 'source_file' in table.column_names:
            source_files.update(table['source_file'].to_pylist())
        if 'record_hash' in table.column_names:
            for h in table['record_hash'].to_pylist():
                if h in record_hashes:
                    duplicates += 1
                else:
                    record_hashes.add(h)

print(f"Bronze NASA total rows: {total_rows}")
print(f"Distinct record hashes: {len(record_hashes)}")
print(f"Duplicate record hashes: {duplicates}")
print(f"Ingested source files in Bronze: {source_files}")
