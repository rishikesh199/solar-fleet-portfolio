import boto3
from botocore import UNSIGNED
from botocore.config import Config
import json

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'

print("--- Checking pvdaq/csv/ ---")
res_csv = s3.list_objects_v2(Bucket=bucket, Prefix='pvdaq/csv/', Delimiter='/')
csv_prefixes = [p['Prefix'] for p in res_csv.get('CommonPrefixes', [])]
print(f"CSV subprefixes count: {len(csv_prefixes)}")
print("Sample CSV prefixes:", csv_prefixes[:10])
csv_contents = res_csv.get('Contents', [])
print("Direct CSV files:", [c['Key'] for c in csv_contents[:10]])

print("\n--- Checking pvdaq/parquet/ ---")
res_pq = s3.list_objects_v2(Bucket=bucket, Prefix='pvdaq/parquet/', Delimiter='/')
pq_prefixes = [p['Prefix'] for p in res_pq.get('CommonPrefixes', [])]
print(f"Parquet subprefixes count: {len(pq_prefixes)}")
print("Sample Parquet prefixes:", pq_prefixes[:10])
pq_contents = res_pq.get('Contents', [])
print("Direct Parquet files:", [c['Key'] for c in pq_contents[:10]])
