import boto3
from botocore import UNSIGNED
from botocore.config import Config

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'

# Check 2023-solar-data-prize subprefixes
res = s3.list_objects_v2(Bucket=bucket, Prefix='pvdaq/2023-solar-data-prize/', Delimiter='/')
prefixes = [p['Prefix'] for p in res.get('CommonPrefixes', [])]
print(f"Total systems in 2023-solar-data-prize: {len(prefixes)}")
print("Sample systems:", prefixes[:10])

# Inspect 2105_OEDI files
print("\n--- Files in 2105_OEDI ---")
res_2105 = s3.list_objects_v2(Bucket=bucket, Prefix='pvdaq/2023-solar-data-prize/2105_OEDI/')
total_bytes = 0
for o in res_2105.get('Contents', []):
    print(o['Key'], o['Size'], o['LastModified'])
    total_bytes += o['Size']
print(f"Total bytes for 2105: {total_bytes:,} ({total_bytes/1024/1024:.2f} MB)")
