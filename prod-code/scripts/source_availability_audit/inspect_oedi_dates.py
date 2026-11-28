import boto3
from botocore import UNSIGNED
from botocore.config import Config
import csv
import io
import re

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'

obj = s3.get_object(Bucket=bucket, Key='pvdaq/csv/systems_20250729.csv')
content = obj['Body'].read().decode('utf-8')
reader = csv.DictReader(io.StringIO(content))
rows = list(reader)

earliest_dates = []
latest_dates = []

for r in rows:
    f_ts = r.get('first_timestamp', '').strip()
    l_ts = r.get('last_timestamp', '').strip()
    if f_ts:
        earliest_dates.append((f_ts, r['system_id'], r['system_public_name']))
    if l_ts:
        latest_dates.append((l_ts, r['system_id'], r['system_public_name']))

# Sort dates
def parse_date_key(ts_str):
    # formats: M/D/YYYY H:M or YYYY-MM-DD
    parts = ts_str.split(' ')[0]
    if '/' in parts:
        m, d, y = parts.split('/')
        return f"{int(y):04d}-{int(m):02d}-{int(d):02d}"
    elif '-' in parts:
        return parts
    return "9999-99-99"

earliest_sorted = sorted(earliest_dates, key=lambda x: parse_date_key(x[0]))
latest_sorted = sorted(latest_dates, key=lambda x: parse_date_key(x[0]), reverse=True)

print("Top 5 Earliest Systems in OEDI:")
for ts, sid, name in earliest_sorted[:5]:
    print(f"  {parse_date_key(ts)}: System {sid} ({name}) - Raw: {ts}")

print("\nTop 5 Latest Systems in OEDI:")
for ts, sid, name in latest_sorted[:5]:
    print(f"  {parse_date_key(ts)}: System {sid} ({name}) - Raw: {ts}")

# Check object counts for System 2105 (Maui) in parquet vs csv
print("\n--- Inspecting Maui Site 2105 in S3 ---")
paginator = s3.get_paginator('list_objects_v2')

csv_objs = []
csv_bytes = 0
for page in paginator.paginate(Bucket=bucket, Prefix='pvdaq/csv/pvdata/system_id=2105/'):
    for o in page.get('Contents', []):
        csv_objs.append(o['Key'])
        csv_bytes += o['Size']

pq_objs = []
pq_bytes = 0
for page in paginator.paginate(Bucket=bucket, Prefix='pvdaq/parquet/pvdata/system_id=2105/'):
    for o in page.get('Contents', []):
        pq_objs.append(o['Key'])
        pq_bytes += o['Size']

print(f"Maui 2105 CSV Objects: {len(csv_objs)}, Bytes: {csv_bytes:,} ({csv_bytes/1024/1024:.2f} MB)")
if csv_objs:
    print(f"  Sample CSV key: {csv_objs[0]}")
    print(f"  Latest CSV key: {csv_objs[-1]}")

print(f"Maui 2105 Parquet Objects: {len(pq_objs)}, Bytes: {pq_bytes:,} ({pq_bytes/1024/1024:.2f} MB)")
if pq_objs:
    print(f"  Sample Parquet key: {pq_objs[0]}")
    print(f"  Latest Parquet key: {pq_objs[-1]}")
