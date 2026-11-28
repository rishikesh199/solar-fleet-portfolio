import boto3
import json

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

tables = [
    'bronze/pvdaq',
    'bronze/nsrdb',
    'bronze/nasa_power',
    'bronze/eia',
    'silver/standardized',
    'silver/deduplicated',
    'silver/enriched',
    'gold/dimensions/dim_site',
    'gold/dimensions/dim_date',
    'gold/facts/fact_generation_interval',
    'gold/facts/fact_weather_hourly',
    'gold/facts/fact_plant_daily'
]

print("=== CANONICAL DELTA LOG METADATA AUDIT ===")

for tbl in tables:
    log_key = f"{tbl}/_delta_log/00000000000000000000.json"
    try:
        obj = s3.get_object(Bucket=bucket, Key=log_key)
        lines = obj['Body'].read().decode('utf-8').split('\n')
        total_records = 0
        file_count = 0
        min_ts = None
        max_ts = None
        
        for l in lines:
            if not l.strip():
                continue
            action = json.loads(l)
            if 'add' in action:
                file_count += 1
                stats_str = action['add'].get('stats')
                if stats_str:
                    stats = json.loads(stats_str)
                    total_records += stats.get('numRecords', 0)
        
        # Check latest commit version by listing _delta_log
        res = s3.list_objects_v2(Bucket=bucket, Prefix=f"{tbl}/_delta_log/", MaxKeys=100)
        log_files = [o['Key'].split('/')[-1] for o in res.get('Contents', []) if o['Key'].endswith('.json')]
        latest_version = sorted(log_files)[-1] if log_files else "none"

        print(f"Table: {tbl}")
        print(f"  Initial Commit (v0): {file_count} files, {total_records:,} records")
        print(f"  Delta Log Versions: {len(log_files)} commits (latest: {latest_version})")
    except Exception as e:
        print(f"Table: {tbl} - Error: {e}")
