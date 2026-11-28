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

# Map all local files in glue/
local_file_map = {}
for root, dirs, files in os.walk('glue'):
    for file in files:
        full_path = os.path.join(root, file).replace('\\', '/')
        local_file_map[file] = full_path

print(f"{'S3 Key':<55} | {'Matched Local Path':<45} | {'Status':<10} | {'S3 SHA-256':<64} | {'Local SHA-256':<64}")
print("=" * 250)

for obj in s3_files:
    key = obj['Key']
    filename = os.path.basename(key)
    
    s3_obj = s3.get_object(Bucket=bucket, Key=key)
    s3_sha256 = hashlib.sha256(s3_obj['Body'].read()).hexdigest()

    local_path = None
    # 1. Direct path check
    direct = key[len('scripts/'):] if key.startswith('scripts/') else key
    if os.path.exists(direct):
        local_path = direct
    elif filename in local_file_map:
        local_path = local_file_map[filename]
        
    local_sha = get_file_sha256(local_path) if local_path else None
    
    if local_sha is None:
        status = "NO_LOCAL"
    elif local_sha == s3_sha256:
        status = "IDENTICAL"
    else:
        status = "DRIFTED"
        
    print(f"{key:<55} | {str(local_path):<45} | {status:<10} | {s3_sha256:<64} | {str(local_sha):<64}")
