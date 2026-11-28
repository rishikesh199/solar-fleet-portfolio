import boto3

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

prefix = 'scale-tests/run_stage2_100gb_20261101_102600_83e2da/'

resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, Delimiter='/')
print("Common prefixes under run_stage2_100gb:")
for cp in resp.get('CommonPrefixes', []):
    print("  ", cp.get('Prefix'))

for obj in resp.get('Contents', []):
    print(f"  {obj['Key']} ({obj['Size']} bytes)")
