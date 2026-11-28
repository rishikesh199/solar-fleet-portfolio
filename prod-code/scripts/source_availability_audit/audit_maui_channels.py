"""Audit exact columns, channels, and row counts of Maui 2105 files."""
import boto3
from botocore import UNSIGNED
from botocore.config import Config
import json

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'
prefix = 'pvdaq/2023-solar-data-prize/2105_OEDI/'

# Load full metadata json
resp = s3.get_object(Bucket=bucket, Key=prefix + 'metadata/2105_system_metadata.json')
meta = json.loads(resp['Body'].read().decode('utf-8'))

print("=== SYSTEM SUMMARY ===")
print("System:", meta.get('System'))
print("Site:", meta.get('Site'))
print("Inverter count in metadata:", len(meta.get('Inverter', {})))
for inv_k, inv_v in meta.get('Inverter', {}).items():
    print(f"  {inv_k}: {inv_v.get('name')} | model: {inv_v.get('model')} | channels: {len(inv_v.get('channels', []))}")

res = s3.list_objects_v2(Bucket=bucket, Prefix=prefix + 'data/')
print("\n=== DATA FILES AUDIT ===")
for o in res.get('Contents', []):
    key = o['Key']
    size = o['Size']
    if size == 0:
        continue
    fn = key.split('/')[-1]
    
    # get header
    resp_head = s3.get_object(Bucket=bucket, Key=key, Range=f'bytes=0-{min(2048, size-1)}')
    first_line = resp_head['Body'].read().decode('utf-8', errors='ignore').splitlines()[0]
    cols = [c.strip() for c in first_line.split(',')]
    print(f"\n{fn} ({size:,} bytes) - {len(cols)} columns:")
    for c in cols:
        print(f"    - {c}")
