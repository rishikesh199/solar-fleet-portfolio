import boto3

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

paginator = s3.get_paginator('list_objects_v2')

print("=== Searching for 100GB artifacts in S3 ===")
found = []
for page in paginator.paginate(Bucket=bucket):
    for obj in page.get('Contents', []):
        k = obj['Key']
        if '049f1a' in k or 'spark' in k.lower() or 'stage2' in k.lower():
            found.append((k, obj['Size']))

for k, sz in found:
    print(f"{k} ({sz} bytes)")
