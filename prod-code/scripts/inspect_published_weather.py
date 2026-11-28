import boto3
import io
import pyarrow.parquet as pq

s3 = boto3.client('s3', region_name='us-east-1')
BUCKET = 'solar-fleet-data-dev-dce2bda6'
prefix = 'gold/published/fact_weather_hourly/latest/data/'
resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
files = [o['Key'] for o in resp.get('Contents', []) if o['Key'].endswith('.parquet')]
print('Total parquet files in published latest:', len(files))

by_key = {}
total_records = 0
for f in files:
    buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=f)['Body'].read())
    t = pq.read_table(buf)
    d = t.to_pydict()
    total_records += t.num_rows
    for lk, ts, ghi in zip(d['weather_location_key'], d['event_timestamp_utc'], d['ghi_w_m2']):
        if lk not in by_key:
            by_key[lk] = {'rows': 0, 'timestamps': set(), 'non_null_ghi': 0}
        by_key[lk]['rows'] += 1
        by_key[lk]['timestamps'].add(str(ts))
        if ghi is not None:
            by_key[lk]['non_null_ghi'] += 1

print(f'\nTotal Records: {total_records}')
print('Location Distribution in S3 Published Weather Snapshot:')
for k in sorted(by_key.keys()):
    d = by_key[k]
    ts_sorted = sorted(d['timestamps'])
    print(f"  Location Key {k}: Rows={d['rows']}, Distinct Timestamps={len(d['timestamps'])}, Non-null GHI={d['non_null_ghi']}, Range=[{ts_sorted[0]} .. {ts_sorted[-1]}]")
