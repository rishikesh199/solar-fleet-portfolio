"""Fast exact newline count across all 15 data files of Maui 2105 using buffered chunks."""
import boto3
from botocore import UNSIGNED
from botocore.config import Config
import time

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'
prefix = 'pvdaq/2023-solar-data-prize/2105_OEDI/data/'

res = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
files = [o for o in res.get('Contents', []) if o['Key'].endswith('.csv')]

print(f"Counting newlines for {len(files)} files...")
t0 = time.time()
file_counts = {}

for o in files:
    key = o['Key']
    size = o['Size']
    fn = key.split('/')[-1]
    
    resp = s3.get_object(Bucket=bucket, Key=key)
    body = resp['Body']
    newlines = 0
    while True:
        chunk = body.read(4 * 1024 * 1024) # 4MB buffer
        if not chunk:
            break
        newlines += chunk.count(b'\n')
    
    file_counts[fn] = (newlines, size)
    print(f"  {fn:30s} : {newlines:10,d} lines ({size:,} bytes)")

t1 = time.time()
print(f"\nCompleted in {t1 - t0:.2f} seconds.")
total_lines = sum(c[0] for c in file_counts.values())
total_bytes = sum(c[1] for c in file_counts.values())
print(f"Total lines across 15 files: {total_lines:,}")
print(f"Total data rows (subtracting 15 header lines): {total_lines - len(files):,}")
print(f"Total bytes: {total_bytes:,} ({total_bytes/1024/1024:.2f} MB)")
