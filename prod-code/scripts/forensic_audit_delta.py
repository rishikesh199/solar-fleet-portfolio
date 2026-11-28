import boto3
import json
import io
import pyarrow.parquet as pq
import pyarrow.compute as pc

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

def get_delta_active_files(prefix):
    log_prefix = f"{prefix}_delta_log/"
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=log_prefix)
    commits = sorted([o['Key'] for o in resp.get('Contents', []) if o['Key'].endswith('.json')])
    
    active_files = set()
    commit_history = []
    
    for c_key in commits:
        body = s3.get_object(Bucket=bucket, Key=c_key)['Body'].read().decode('utf-8')
        lines = [json.loads(line) for line in body.strip().split('\n') if line.strip()]
        adds = []
        removes = []
        commit_info = {}
        for action in lines:
            if 'add' in action:
                path = action['add']['path']
                active_files.add(path)
                adds.append(path)
            elif 'remove' in action:
                path = action['remove']['path']
                if path in active_files:
                    active_files.remove(path)
                removes.append(path)
            elif 'commitInfo' in action:
                commit_info = action['commitInfo']
        commit_history.append({
            'commit': c_key.split('/')[-1],
            'adds_count': len(adds),
            'removes_count': len(removes),
            'active_after_commit': len(active_files),
            'operation': commit_info.get('operation')
        })
    return active_files, commit_history

print('=== Delta Log: silver/nasa_power_hourly ===')
nasa_files, nasa_history = get_delta_active_files('silver/nasa_power_hourly/')
for h in nasa_history:
    print(h)
print(f"Total active files in silver/nasa_power_hourly: {len(nasa_files)}")

nasa_rows = 0
nasa_sentinels_nullified = 0
nasa_negatives = 0
location_dist = {}
source_dist = {}

for f_path in sorted(nasa_files):
    full_key = f"silver/nasa_power_hourly/{f_path}"
    obj = s3.get_object(Bucket=bucket, Key=full_key)
    table = pq.read_table(io.BytesIO(obj['Body'].read()))
    nasa_rows += table.num_rows
    
    col_ghi = table['allsky_sfc_sw_dwn_w_m2']
    nasa_sentinels_nullified += col_ghi.null_count
    
    # Negative check (ignoring nulls)
    valid_ghi = col_ghi.drop_null()
    neg_count = pc.sum(pc.less(valid_ghi, 0)).as_py() or 0
    nasa_negatives += neg_count
    
    loc_col = table['location_id'].to_pylist()
    for loc in loc_col:
        location_dist[loc] = location_dist.get(loc, 0) + 1
        
    src_col = table['source_system'].to_pylist()
    for src in src_col:
        source_dist[src] = source_dist.get(src, 0) + 1

print(f"Silver NASA rows: {nasa_rows}")
print(f"Silver NASA nullified sentinels: {nasa_sentinels_nullified}")
print(f"Silver NASA negative GHI: {nasa_negatives}")
print("Location distribution:", location_dist)
print("Source distribution:", source_dist)

print('\n=== Delta Log: silver/nsrdb_hourly ===')
nsrdb_files, nsrdb_history = get_delta_active_files('silver/nsrdb_hourly/')
print(f"Total commits: {len(nsrdb_history)}, active files: {len(nsrdb_files)}")
nsrdb_rows = 0
nsrdb_locs = {}
for f_path in sorted(nsrdb_files):
    full_key = f"silver/nsrdb_hourly/{f_path}"
    obj = s3.get_object(Bucket=bucket, Key=full_key)
    table = pq.read_table(io.BytesIO(obj['Body'].read()))
    nsrdb_rows += table.num_rows
    for loc in table['location_id'].to_pylist():
        nsrdb_locs[loc] = nsrdb_locs.get(loc, 0) + 1

print(f"Silver NSRDB rows: {nsrdb_rows}")
print("NSRDB Location distribution:", nsrdb_locs)

print('\n=== Published Parquet Snapshot: gold/published/fact_weather_hourly/latest/data/ ===')
resp = s3.list_objects_v2(Bucket=bucket, Prefix='gold/published/fact_weather_hourly/latest/data/')
pub_keys = [o['Key'] for o in resp.get('Contents', []) if o['Key'].endswith('.parquet')]
print(f"Published latest parquet files count: {len(pub_keys)}")

pub_rows = 0
pub_null_ghi = 0
pub_neg_ghi = 0
pub_locs = {}

for k in pub_keys:
    obj = s3.get_object(Bucket=bucket, Key=k)
    table = pq.read_table(io.BytesIO(obj['Body'].read()))
    pub_rows += table.num_rows
    col_ghi = table['ghi_w_m2']
    pub_null_ghi += col_ghi.null_count
    valid_ghi = col_ghi.drop_null()
    neg_count = pc.sum(pc.less(valid_ghi, 0)).as_py() or 0
    pub_neg_ghi += neg_count
    for loc in table['weather_location_key'].to_pylist():
        pub_locs[loc] = pub_locs.get(loc, 0) + 1

print(f"Published Gold Weather rows: {pub_rows}")
print(f"Published Gold Weather null GHI: {pub_null_ghi}")
print(f"Published Gold Weather negative GHI: {pub_neg_ghi}")
print("Published Gold Weather location distribution (weather_location_key):", pub_locs)
