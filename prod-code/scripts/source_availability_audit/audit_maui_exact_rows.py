"""Count rows and check exact min/max timestamps for all 15 data files of Maui 2105."""
import boto3
from botocore import UNSIGNED
from botocore.config import Config
import io

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'
prefix = 'pvdaq/2023-solar-data-prize/2105_OEDI/data/'

res = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
files = [o['Key'] for o in res.get('Contents', []) if o['Key'].endswith('.csv')]

print(f"Auditing {len(files)} CSV files...")

results = []
for k in files:
    fn = k.split('/')[-1]
    # To count rows without downloading the whole file, we can stream chunks or read
    # Since total size of all 15 files is ~198MB, let's stream lines
    resp = s3.get_object(Bucket=bucket, Key=k)
    count = 0
    first_ts = None
    last_ts = None
    
    # Read streaming lines
    for line in resp['Body'].iter_lines():
        if not line:
            continue
        line_str = line.decode('utf-8', errors='ignore')
        parts = line_str.split(',')
        if count == 0:
            header = parts
        elif count == 1:
            first_ts = parts[0]
            last_ts = parts[0]
        else:
            if parts[0]:
                last_ts = parts[0]
        count += 1
        
    data_rows = count - 1
    results.append({
        'file': fn,
        'rows': data_rows,
        'first_ts': first_ts,
        'last_ts': last_ts
    })
    print(f"{fn:30s} | Rows: {data_rows:10,d} | Start: {first_ts} | End: {last_ts}")

print("\n=== SUMMARY ===")
total_rows = sum(r['rows'] for r in results)
print(f"Total rows across all files: {total_rows:,}")
