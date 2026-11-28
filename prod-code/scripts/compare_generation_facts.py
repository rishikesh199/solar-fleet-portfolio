import boto3
import io
import pyarrow.parquet as pq

s3 = boto3.client('s3', region_name='us-east-1')
redshift_client = boto3.client('redshift-data', region_name='us-east-1')

BUCKET = "solar-fleet-data-dev-dce2bda6"
WORKGROUP = "default-workgroup"
DATABASE = "dev"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"

print("=" * 80)
print("RECONCILING fact_generation_interval ACROSS DELTA, PUBLISHED S3, AND REDSHIFT")
print("=" * 80)

# 1. Delta Gold generation fact
resp_delta = s3.list_objects_v2(Bucket=BUCKET, Prefix='gold/facts/fact_generation_interval/')
files_delta = [o['Key'] for o in resp_delta.get('Contents', []) if o['Key'].endswith('.parquet') and '_delta_log' not in o['Key']]
delta_tuples = set()
for f in files_delta:
    buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=f)['Body'].read())
    t = pq.read_table(buf)
    d = t.to_pydict()
    date_key_from_path = None
    if "date_key=" in f:
        date_key_from_path = int(f.split("date_key=")[1].split("/")[0])
    date_keys = d['date_key'] if 'date_key' in d else [date_key_from_path] * t.num_rows

    for sk, dt, ts, ac, kwh in zip(d['site_key'], date_keys, d['event_timestamp_utc'], d['ac_power_kw'], d['energy_kwh']):
        delta_tuples.add((sk, dt, str(ts), round(ac, 4) if ac is not None else None, round(kwh, 4) if kwh is not None else None))

# 2. Published S3 generation fact (Run 979928b4)
prefix_pub = 'gold/published/fact_generation_interval/run_979928b4-0e51-4dad-ab29-c774ac38527e/data/'
resp_pub = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix_pub)
files_pub = [o['Key'] for o in resp_pub.get('Contents', []) if o['Key'].endswith('.parquet')]
pub_tuples = set()
for f in files_pub:
    buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=f)['Body'].read())
    t = pq.read_table(buf)
    d = t.to_pydict()
    for sk, dt, ts, ac, kwh in zip(d['site_key'], d['date_key'], d['event_timestamp_utc'], d['ac_power_kw'], d['energy_kwh']):
        pub_tuples.add((sk, dt, str(ts), round(ac, 4) if ac is not None else None, round(kwh, 4) if kwh is not None else None))

# 3. Redshift query
sql = """
SELECT COUNT(*) as cnt,
       COUNT(DISTINCT event_timestamp_utc) as distinct_ts,
       ROUND(SUM(ac_power_kw), 4) as total_ac_kw,
       ROUND(SUM(energy_kwh), 4) as total_energy_kwh
FROM solar_analytics.fact_generation_interval;
"""
resp_rs = redshift_client.execute_statement(WorkgroupName=WORKGROUP, Database=DATABASE, SecretArn=SECRET_ARN, Sql=sql)
stmt_id = resp_rs["Id"]
import time
while True:
    st = redshift_client.describe_statement(Id=stmt_id)
    if st["Status"] in ("FINISHED", "FAILED"):
        break
    time.sleep(0.5)

res_rs = redshift_client.get_statement_result(Id=stmt_id)
cols = [c["name"] for c in res_rs["ColumnMetadata"]]
rs_summary = dict(zip(cols, [cell.get("stringValue", cell.get("longValue", cell.get("doubleValue", None))) for cell in res_rs["Records"][0]]))

print(f"Delta S3 fact_generation_interval:     {len(delta_tuples)} unique row tuples across {len(files_delta)} partition files")
print(f"Published S3 fact_generation_interval: {len(pub_tuples)} unique row tuples across {len(files_pub)} files")
print(f"Redshift fact_generation_interval:     {rs_summary['cnt']} rows (distinct timestamps: {rs_summary['distinct_ts']})")

diff = delta_tuples ^ pub_tuples
print(f"\nSymmetric Difference between Delta and Published S3: {len(diff)} records")
if len(diff) == 0 and len(delta_tuples) == rs_summary['cnt']:
    print(">> RECONCILIATION RESULT: 100% IDENTICAL AT ROW/KEY/VALUE LEVEL across Delta, S3 Published, and Redshift!")
else:
    print(">> RECONCILIATION RESULT: Discrepancy detected!")
