import boto3
import hashlib
import os
import json

s3 = boto3.client('s3', region_name='us-east-1')
glue = boto3.client('glue', region_name='us-east-1')
quotas = boto3.client('service-quotas', region_name='us-east-1')

bucket = 'solar-fleet-data-dev-dce2bda6'

def get_sha256_bytes(b):
    return hashlib.sha256(b).hexdigest()

def get_file_sha256(path):
    with open(path, 'rb') as f:
        return hashlib.sha256(f.read()).hexdigest()

print("=== 1. Live S3 Scripts vs Local SHA-256 ===")
resp = s3.list_objects_v2(Bucket=bucket, Prefix='scripts/')
s3_files = resp.get('Contents', [])
for obj in s3_files:
    key = obj['Key']
    size = obj['Size']
    s3_obj = s3.get_object(Bucket=bucket, Key=key)
    body = s3_obj['Body'].read()
    s3_sha256 = get_sha256_bytes(body)
    
    # Try finding local matching file
    local_match = None
    possible_local = [
        key,
        key.replace('scripts/benchmarks/', 'glue/benchmarks/'),
        key.replace('scripts/', 'glue/benchmarks/'),
        key.replace('scripts/', 'glue/utils/'),
        key.replace('scripts/', 'glue/')
    ]
    for p in possible_local:
        if os.path.exists(p):
            local_match = p
            break
            
    local_sha = get_file_sha256(local_match) if local_match else "FILE_NOT_FOUND"
    match_str = "MATCH" if s3_sha256 == local_sha else "DIFFERENT"
    print(f"S3 Key: {key}")
    print(f"  Size: {size} bytes")
    print(f"  S3 SHA-256:    {s3_sha256}")
    print(f"  Local Match:   {local_match} -> {local_sha}")
    print(f"  Status:        {match_str}\n")

print("\n=== 2. AWS Glue Service Quotas in us-east-1 ===")
try:
    paginator = quotas.get_paginator('list_service_quotas')
    glue_quotas = []
    for page in paginator.paginate(ServiceCode='glue'):
        for q in page['Quotas']:
            name = q['QuotaName']
            val = q['Value']
            unit = q.get('Unit', 'None')
            code = q.get('QuotaCode', '')
            if any(k in name.lower() for k in ['dpu', 'worker', 'concurrent', 'job']):
                glue_quotas.append((name, code, val, unit))
                print(f"  {name} [{code}]: {val} ({unit})")
except Exception as e:
    print(f"Error querying service quotas: {e}")

print("\n=== 3. AWS Glue Existing Jobs ===")
jobs_resp = glue.get_jobs()
for j in jobs_resp.get('Jobs', []):
    print(f"Job: {j['Name']}, WorkerType: {j.get('WorkerType')}, NumberOfWorkers: {j.get('NumberOfWorkers')}, MaxCapacity: {j.get('MaxCapacity')}, GlueVersion: {j.get('GlueVersion')}")
