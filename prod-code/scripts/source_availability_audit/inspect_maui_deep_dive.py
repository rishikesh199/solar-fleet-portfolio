"""Deep dive inspection of Maui Site 2105 in OEDI."""
import boto3
from botocore import UNSIGNED
from botocore.config import Config
import json
import io

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'
prefix = 'pvdaq/2023-solar-data-prize/2105_OEDI/'

res = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
contents = res.get('Contents', [])
print(f"Total files in {prefix}: {len(contents)}")

metadata_files = []
csv_files = []

for o in contents:
    key = o['Key']
    size = o['Size']
    print(f"File: {key} ({size:,} bytes)")
    if key.endswith('.json'):
        metadata_files.append((key, size))
    elif key.endswith('.csv'):
        csv_files.append((key, size))

print("\n--- Inspecting JSON Metadata Files ---")
for key, size in metadata_files:
    resp = s3.get_object(Bucket=bucket, Key=key)
    body = resp['Body'].read().decode('utf-8', errors='ignore')
    print(f"\nMetadata File: {key}")
    try:
        data = json.loads(body)
        print(json.dumps(data, indent=2)[:1000])
    except Exception as e:
        print(f"Text content preview:\n{body[:1000]}")

print("\n--- Inspecting CSV Files (Sample First & Last Lines) ---")
for key, size in csv_files:
    filename = key.split('/')[-1]
    # Read first 4KB to get header and first rows
    resp_head = s3.get_object(Bucket=bucket, Key=key, Range='bytes=0-4096')
    head_bytes = resp_head['Body'].read()
    head_lines = head_bytes.decode('utf-8', errors='ignore').splitlines()
    header = head_lines[0] if head_lines else "EMPTY"
    first_row = head_lines[1] if len(head_lines) > 1 else "NO_ROW"
    
    # Read last 4KB to get tail
    tail_start = max(0, size - 4096)
    resp_tail = s3.get_object(Bucket=bucket, Key=key, Range=f'bytes={tail_start}-{size-1}')
    tail_bytes = resp_tail['Body'].read()
    tail_lines = tail_bytes.decode('utf-8', errors='ignore').splitlines()
    last_row = tail_lines[-1] if tail_lines else "NO_ROW"
    if not last_row and len(tail_lines) > 1:
        last_row = tail_lines[-2]
        
    print(f"\nCSV: {filename} ({size:,} bytes)")
    print(f"  Header: {header[:120]}")
    print(f"  First Row: {first_row[:120]}")
    print(f"  Last Row:  {last_row[:120]}")
