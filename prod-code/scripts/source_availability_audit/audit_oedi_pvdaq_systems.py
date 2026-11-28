import boto3
from botocore import UNSIGNED
from botocore.config import Config
import csv
import io

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'

# Check the latest systems CSV
latest_csv_key = 'pvdaq/csv/systems_20250729.csv'
try:
    obj = s3.get_object(Bucket=bucket, Key=latest_csv_key)
    content = obj['Body'].read().decode('utf-8')
    reader = csv.DictReader(io.StringIO(content))
    systems_2025 = list(reader)
    print(f"Latest systems CSV ({latest_csv_key}) has {len(systems_2025)} systems.")
    print("Fieldnames:", reader.fieldnames)
except Exception as e:
    print(f"Could not load {latest_csv_key}: {e}")

# Check pvdaq/csv/pvdata/ prefixes
print("\n--- Listing pvdaq/csv/pvdata/ prefixes ---")
paginator = s3.get_paginator('list_objects_v2')
csv_systems = []
for page in paginator.paginate(Bucket=bucket, Prefix='pvdaq/csv/pvdata/', Delimiter='/'):
    for p in page.get('CommonPrefixes', []):
        csv_systems.append(p['Prefix'])
print(f"Total system prefixes in pvdaq/csv/pvdata/: {len(csv_systems)}")
print("Sample csv system prefixes:", csv_systems[:10])

# Check pvdaq/parquet/pvdata/ prefixes
print("\n--- Listing pvdaq/parquet/pvdata/ prefixes ---")
pq_systems = []
for page in paginator.paginate(Bucket=bucket, Prefix='pvdaq/parquet/pvdata/', Delimiter='/'):
    for p in page.get('CommonPrefixes', []):
        pq_systems.append(p['Prefix'])
print(f"Total system prefixes in pvdaq/parquet/pvdata/: {len(pq_systems)}")
print("Sample parquet system prefixes:", pq_systems[:10])
