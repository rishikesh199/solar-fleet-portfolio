"""Inspect timestamp intervals for Maui 2105 files."""
import boto3
from botocore import UNSIGNED
from botocore.config import Config
from datetime import datetime
import io

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'
prefix = 'pvdaq/2023-solar-data-prize/2105_OEDI/data/'

files = [
    '2105_meter_data.csv',
    '2105_irradiance_data.csv',
    '2105_environment_1_data.csv',
    '2105_inv01_data.csv',
    '2105_inv02_data.csv'
]

for fn in files:
    key = prefix + fn
    # fetch first 200 lines
    resp = s3.get_object(Bucket=bucket, Key=key, Range='bytes=0-10000')
    lines = resp['Body'].read().decode('utf-8', errors='ignore').splitlines()
    header = lines[0].split(',')
    ts_col = header[0]
    timestamps = []
    for l in lines[1:50]:
        parts = l.split(',')
        if parts and parts[0]:
            try:
                dt = datetime.fromisoformat(parts[0].replace(' ', 'T'))
                timestamps.append(dt)
            except Exception:
                pass
    if len(timestamps) > 1:
        deltas = [(timestamps[i] - timestamps[i-1]).total_seconds() for i in range(1, len(timestamps))]
        print(f"File {fn}:")
        print(f"  First 3 timestamps: {timestamps[:3]}")
        print(f"  Delta seconds sample: {deltas[:5]}")
