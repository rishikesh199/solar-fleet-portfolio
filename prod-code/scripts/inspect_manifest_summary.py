import boto3
import json

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

key = 'scale-tests/run_stage2_100gb_20261101_102600_83e2da/manifests/s3_source_manifest.json'
obj = s3.get_object(Bucket=bucket, Key=key)
manifest = json.loads(obj['Body'].read().decode('utf-8'))

for k, v in manifest.items():
    if not isinstance(v, list):
        print(f"{k}: {v}")
    else:
        print(f"{k}: [list with {len(v)} items]")
