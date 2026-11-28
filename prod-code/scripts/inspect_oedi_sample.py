"""Inspect real OEDI PVDAQ metadata and sample data records using bounded byte ranges."""
import boto3
from botocore import UNSIGNED
from botocore.client import Config
import json

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED), region_name='us-west-2')
bucket = 'oedi-data-lake'

# 1. Read metadata sample
meta_key = 'pvdaq/2023-solar-data-prize/2105_OEDI/metadata/2105_system_metadata.json'
print(f"--- 1. Real Metadata: s3://{bucket}/{meta_key} ---")
meta_resp = s3.get_object(Bucket=bucket, Key=meta_key, Range='bytes=0-3000')
meta_raw = meta_resp['Body'].read().decode('utf-8', errors='ignore')
# Find first closed JSON structure or print snippet
print(meta_raw[:1500])

# 2. Read telemetry data sample (first 1000 bytes of meter_data.csv)
meter_key = 'pvdaq/2023-solar-data-prize/2105_OEDI/data/2105_meter_data.csv'
print(f"\n--- 2. Real Telemetry: s3://{bucket}/{meter_key} ---")
data_resp = s3.get_object(Bucket=bucket, Key=meter_key, Range='bytes=0-1000')
data_raw = data_resp['Body'].read().decode('utf-8', errors='ignore')
lines = data_raw.splitlines()
print(f"Header: {lines[0] if len(lines) > 0 else 'N/A'}")
for i, line in enumerate(lines[1:6], 1):
    print(f"Row {i}: {line}")

# 3. Read inverter data sample (first 1000 bytes of inv01_data.csv)
inv_key = 'pvdaq/2023-solar-data-prize/2105_OEDI/data/2105_inv01_data.csv'
print(f"\n--- 3. Real Inverter Telemetry: s3://{bucket}/{inv_key} ---")
inv_resp = s3.get_object(Bucket=bucket, Key=inv_key, Range='bytes=0-1000')
inv_raw = inv_resp['Body'].read().decode('utf-8', errors='ignore')
inv_lines = inv_raw.splitlines()
print(f"Header: {inv_lines[0] if len(inv_lines) > 0 else 'N/A'}")
for i, line in enumerate(inv_lines[1:6], 1):
    print(f"Row {i}: {line}")
