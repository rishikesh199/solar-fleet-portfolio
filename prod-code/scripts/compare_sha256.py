import boto3
import hashlib
import os

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

def get_file_sha256(path):
    if not os.path.exists(path):
        return None
    with open(path, 'rb') as f:
        return hashlib.sha256(f.read()).hexdigest()

resp = s3.list_objects_v2(Bucket=bucket, Prefix='scripts/')
s3_files = resp.get('Contents', [])

print(f"{'S3 Key':<55} | {'Local Path':<45} | {'Match?':<8} | {'S3 SHA-256':<64} | {'Local SHA-256':<64}")
print("-" * 250)

for obj in s3_files:
    key = obj['Key']
    s3_obj = s3.get_object(Bucket=bucket, Key=key)
    body = s3_obj['Body'].read()
    s3_sha256 = hashlib.sha256(body).hexdigest()

    # Determine candidate local paths
    candidates = []
    if key.startswith('scripts/glue/'):
        candidates.append(key[len('scripts/'):]) # e.g. glue/benchmarks/...
    elif key.startswith('scripts/'):
        candidates.append('glue/' + key[len('scripts/'):])
        candidates.append(key)
    
    local_path = None
    local_sha = None
    for cand in candidates:
        if os.path.exists(cand):
            local_path = cand
            local_sha = get_file_sha256(cand)
            break
            
    match_status = "MATCH" if (local_sha and local_sha == s3_sha256) else ("DIFFERENT" if local_sha else "NO_LOCAL")
    print(f"{key:<55} | {str(local_path):<45} | {match_status:<8} | {s3_sha256:<64} | {str(local_sha):<64}")
