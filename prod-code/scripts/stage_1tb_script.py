import boto3
import hashlib

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

local_path = 'glue/benchmarks/benchmark_stage3_1tb.py'
s3_key = 'scripts/glue/benchmarks/benchmark_stage3_1tb.py'

with open(local_path, 'rb') as f:
    content = f.read()
    local_sha = hashlib.sha256(content).hexdigest()

print(f"Uploading {local_path} to s3://{bucket}/{s3_key}...")
s3.put_object(
    Bucket=bucket,
    Key=s3_key,
    Body=content,
    ContentType='text/x-python'
)

# Verify uploaded S3 object
obj = s3.get_object(Bucket=bucket, Key=s3_key)
s3_sha = hashlib.sha256(obj['Body'].read()).hexdigest()

print(f"Local SHA-256: {local_sha}")
print(f"S3 SHA-256:    {s3_sha}")
print(f"Match:         {local_sha == s3_sha}")
