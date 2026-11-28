import boto3
import json
import io
import pyarrow.parquet as pq

s3 = boto3.client('s3', region_name='us-east-1')
redshift_client = boto3.client('redshift-data', region_name='us-east-1')
BUCKET = "solar-fleet-data-dev-dce2bda6"
WORKGROUP = "default-workgroup"
DATABASE = "dev"

print("=" * 80)
print("ITEM 4: ROW COUNTS AND TIMESTAMP RANGES ACROSS LAYERS GROUPED BY LOCATION")
print("=" * 80)

# 1. Location definitions:
# Maui: lat ~ 20.88, lon ~ -156.34 -> Key 4
# Phoenix: lat ~ 33.45, lon ~ -112.07 -> Key 3
# Denver: lat ~ 39.74, lon ~ -104.99 -> Key 2
# Golden: lat ~ 39.74, lon ~ -105.18 -> Key 1

def classify_loc(lat, lon):
    if lat < 25:
        return 4, "Maui, HI (Site 2105)"
    elif lon < -110:
        return 3, "Phoenix, AZ (Site 1275)"
    elif lon > -105.1:
        return 2, "Denver, CO (Site 1202)"
    else:
        return 1, "Golden, CO (Site 10)"

# 1. BRONZE NASA POWER
print("\n--- 1. BRONZE NASA POWER (Latest Delta View) ---")
# To get the exact active rows from Delta, let's read Delta commit or parse files added in commit 1 and 0 that are not removed
# Since commit 1 added 696 rows and 0 had the previous, let's see active files in delta log
log0 = json.loads(s3.get_object(Bucket=BUCKET, Key='bronze/nasa_power/_delta_log/00000000000000000000.json')['Body'].read().decode('utf-8').split('\n')[0])
# Or better, let's read the parquet files and group by (lat, lon)
bronze_objs = s3.list_objects_v2(Bucket=BUCKET, Prefix='bronze/nasa_power/')
files = [o['Key'] for o in bronze_objs['Contents'] if o['Key'].endswith('.parquet')]
loc_data_bronze = {}
for f in files:
    buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=f)['Body'].read())
    t = pq.read_table(buf).to_pydict()
    for lat, lon, ts in zip(t['latitude'], t['longitude'], t['raw_timestamp']):
        key, name = classify_loc(lat, lon)
        if key not in loc_data_bronze:
            loc_data_bronze[key] = {'name': name, 'timestamps': set(), 'rows': 0}
        loc_data_bronze[key]['rows'] += 1
        loc_data_bronze[key]['timestamps'].add(str(ts))

for k in sorted(loc_data_bronze.keys()):
    d = loc_data_bronze[k]
    ts_sorted = sorted(d['timestamps'])
    print(f"Key {k} ({d['name']}): Parquet Rows={d['rows']}, Distinct Timestamps={len(d['timestamps'])}, Range=[{ts_sorted[0]} .. {ts_sorted[-1]}]")

# 2. SILVER NASA POWER HOURLY
print("\n--- 2. SILVER NASA POWER HOURLY (silver/nasa_power_hourly/) ---")
silver_objs = s3.list_objects_v2(Bucket=BUCKET, Prefix='silver/nasa_power_hourly/')
files_silv = [o['Key'] for o in silver_objs.get('Contents', []) if o['Key'].endswith('.parquet')]
loc_data_silv = {}
for f in files_silv:
    buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=f)['Body'].read())
    t = pq.read_table(buf).to_pydict()
    for lat, lon, ts in zip(t['latitude'], t['longitude'], t['event_timestamp_utc']):
        key, name = classify_loc(lat, lon)
        if key not in loc_data_silv:
            loc_data_silv[key] = {'name': name, 'timestamps': set(), 'rows': 0}
        loc_data_silv[key]['rows'] += 1
        loc_data_silv[key]['timestamps'].add(str(ts))

for k in sorted(loc_data_silv.keys()):
    d = loc_data_silv[k]
    ts_sorted = sorted(d['timestamps'])
    print(f"Key {k} ({d['name']}): Parquet Rows={d['rows']}, Distinct Timestamps={len(d['timestamps'])}, Range=[{ts_sorted[0]} .. {ts_sorted[-1]}]")

# 3. GOLD FACT WEATHER HOURLY (S3 Published Run)
print("\n--- 3. GOLD fact_weather_hourly (S3 Published Run 979928b4-0e51-4dad-ab29-c774ac38527e) ---")
run_id = "979928b4-0e51-4dad-ab29-c774ac38527e"
gold_prefix = f"gold/published/fact_weather_hourly/run_{run_id}/data/"
gold_objs = s3.list_objects_v2(Bucket=BUCKET, Prefix=gold_prefix)
gold_files = [o['Key'] for o in gold_objs.get('Contents', []) if o['Key'].endswith('.parquet')]
loc_data_gold = {}
for f in gold_files:
    buf = io.BytesIO(s3.get_object(Bucket=BUCKET, Key=f)['Body'].read())
    t = pq.read_table(buf).to_pydict()
    for loc_k, ts in zip(t['weather_location_key'], t['event_timestamp_utc']):
        if loc_k not in loc_data_gold:
            loc_data_gold[loc_k] = {'timestamps': set(), 'rows': 0}
        loc_data_gold[loc_k]['rows'] += 1
        loc_data_gold[loc_k]['timestamps'].add(str(ts))

for k in sorted(loc_data_gold.keys()):
    d = loc_data_gold[k]
    ts_sorted = sorted(d['timestamps'])
    print(f"Weather Location Key {k}: Rows={d['rows']}, Distinct Timestamps={len(d['timestamps'])}, Range=[{ts_sorted[0]} .. {ts_sorted[-1]}]")

# 4. REDSHIFT TABLE fact_weather_hourly
print("\n--- 4. REDSHIFT fact_weather_hourly (Direct Query) ---")
sql = """
SELECT weather_location_key,
       COUNT(*) as row_count,
       COUNT(DISTINCT event_timestamp_utc) as distinct_ts_count,
       MIN(event_timestamp_utc) as min_ts,
       MAX(event_timestamp_utc) as max_ts
FROM solar_analytics.fact_weather_hourly
GROUP BY weather_location_key
ORDER BY weather_location_key;
"""
resp = redshift_client.execute_statement(WorkgroupName=WORKGROUP, Database=DATABASE, Sql=sql)
stmt_id = resp["Id"]
import time
while True:
    st = redshift_client.describe_statement(Id=stmt_id)
    if st["Status"] in ("FINISHED", "FAILED", "ABORTED"):
        break
    time.sleep(1)

if st["Status"] == "FINISHED":
    res = redshift_client.get_statement_result(Id=stmt_id)
    cols = [c["name"] for c in res["ColumnMetadata"]]
    for r in res.get("Records", []):
        row = [cell.get("stringValue", cell.get("longValue", cell.get("doubleValue", ""))) for cell in r]
        print(" ", dict(zip(cols, row)))
else:
    print("Redshift query failed:", st.get("Error"))
