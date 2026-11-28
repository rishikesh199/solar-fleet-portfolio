import boto3

s3 = boto3.client('s3')
bucket = 'solar-fleet-data-dev-dce2bda6'
resp = s3.list_objects_v2(Bucket=bucket, Prefix='raw/pvdaq/site_id=2105/')

for obj in resp.get('Contents', []):
    key = obj['Key']
    if key.endswith('.csv'):
        raw = s3.get_object(Bucket=bucket, Key=key)['Body'].read(500).decode('utf-8', errors='ignore')
        lines = [line.strip() for line in raw.split('\n') if line.strip()]
        header = lines[0] if lines else 'EMPTY'
        sample = lines[1] if len(lines) > 1 else 'NO_DATA'
        fname = key.split('/')[-1]
        print(f"FILE: {fname}")
        print(f"  HEADER: {header}")
        print(f"  SAMPLE: {sample[:120]}")
