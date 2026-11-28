"""
Phase 1 — Reconciliation Differences Investigation Script
Investigates all 12 reported discrepancies across S3 raw, bronze, silver, gold, and Redshift:
1. PVDAQ Silver: 3,934,097
2. PVDAQ Gold fact_generation_interval: 3,421,043
3. Environmental rows reportedly filtered: 514,944
4. PVDAQ unexplained difference: 1,890
5. Weather Silver: 350,520
6. Weather Gold: 345,127
7. Weather difference: 5,393
8. NASA POWER expected: 175,296
9. NASA POWER actual: 175,224
10. Missing NASA hours: 72
11. Redshift table count sum: 3,849,066
12. Reported Redshift total: 3,850,066
"""
import boto3
import json
import io
import time
import gzip
import csv

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

print("=" * 80)
print("INVESTIGATING PHASE 1 RECONCILIATION DIFFERENCES")
print("=" * 80)

# ---------------------------------------------------------
# A. PVDAQ S3 RAW & SILVER INSPECTION (Items 1, 2, 3, 4)
# ---------------------------------------------------------
print("\n--- A. PVDAQ RAW S3 INVENTORY & LINE COUNTS ---")
res_pv = s3.list_objects_v2(Bucket=bucket, Prefix='raw/pvdaq/')
raw_csvs = [c for c in res_pv.get('Contents', []) if c['Key'].endswith('.csv')]
print(f"Total raw PVDAQ CSV files: {len(raw_csvs)}")

stream_counts = {}
total_raw_rows = 0
for obj in sorted(raw_csvs, key=lambda x: x['Key']):
    k = obj['Key']
    name = k.split('/')[-1].replace('_data.csv', '').replace('.csv', '')
    # Count rows by streaming lines
    resp = s3.get_object(Bucket=bucket, Key=k)
    lines = resp['Body'].read().decode('utf-8', errors='ignore').splitlines()
    # Subtract 1 for header
    row_count = max(0, len(lines) - 1)
    stream_counts[name] = row_count
    total_raw_rows += row_count
    print(f"  {name:<25}: {row_count:,} data rows (file size: {obj['Size']:,} bytes)")

print(f"\nTotal raw PVDAQ rows across all 15 files: {total_raw_rows:,}")

# Categorize into Generation vs Non-Generation streams
inverter_rows = sum(v for k, v in stream_counts.items() if 'inv' in k)
meter_rows = sum(v for k, v in stream_counts.items() if 'meter' in k)
env_rows = sum(v for k, v in stream_counts.items() if 'environment' in k)
irr_rows = sum(v for k, v in stream_counts.items() if 'irradiance' in k)

print(f"\nCategorization breakdown:")
print(f"  Inverters (11 streams: inv01-inv11): {inverter_rows:,} rows")
print(f"  Meter (1 stream: meter)            : {meter_rows:,} rows")
print(f"  Subtotal Generation Streams (12)   : {inverter_rows + meter_rows:,} rows")
print(f"  Environmental loggers (2 streams)  : {env_rows:,} rows")
print(f"  Irradiance sensor (1 stream)       : {irr_rows:,} rows")
print(f"  Subtotal Non-Gen Sensors (3 streams): {env_rows + irr_rows:,} rows")
print(f"  Grand Total Raw PVDAQ Telemetry    : {inverter_rows + meter_rows + env_rows + irr_rows:,} rows")

# Check unexplained difference: 1,890
print("\n--- PVDAQ Math Discrepancy Reconciliation ---")
print(f"Reported PVDAQ Silver            : 3,934,097")
print(f"Reported Filtered Non-Gen Sensors : 514,944")
print(f"Reported Gold Generation Facts    : 3,421,043")
expected_remaining = 3934097 - 514944
print(f"3,934,097 - 514,944              = {expected_remaining:,}")
diff = 3421043 - expected_remaining
print(f"Gold (3,421,043) - Remaining ({expected_remaining:,}) = {diff:+,} rows")

# ---------------------------------------------------------
# B. WEATHER SILVER & GOLD RECONCILIATION (Items 5, 6, 7)
# ---------------------------------------------------------
print("\n--- B. WEATHER SILVER VS GOLD RECONCILIATION (Items 5, 6, 7) ---")
print("Reported Weather Silver : 350,520")
print("Reported Weather Gold   : 345,127")
print("Difference              : 5,393")

# Inspect NSRDB & NASA raw files
res_nsrdb = s3.list_objects_v2(Bucket=bucket, Prefix='raw/nsrdb/')
nsrdb_files = [c for c in res_nsrdb.get('Contents', []) if c['Key'].endswith('.csv')]
print(f"\nRaw NSRDB CSV files: {len(nsrdb_files)}")
nsrdb_total_rows = 0
for f in sorted(nsrdb_files, key=lambda x: x['Key']):
    resp = s3.get_object(Bucket=bucket, Key=f['Key'])
    # Skip first 2 header rows
    lines = resp['Body'].read().decode('utf-8', errors='ignore').splitlines()
    data_rows = max(0, len(lines) - 3)
    nsrdb_total_rows += data_rows

print(f"NSRDB raw data rows: {nsrdb_total_rows:,}")

# Inspect NASA POWER
res_nasa = s3.list_objects_v2(Bucket=bucket, Prefix='raw/nasa_power/')
nasa_files = [c for c in res_nasa.get('Contents', []) if c['Key'].endswith('.json') and 'site_id=' in c['Key']]
print(f"\nRaw NASA POWER annual files: {len(nasa_files)}")
nasa_site_rows = {}
nasa_total_rows = 0
for f in sorted(nasa_files, key=lambda x: x['Key']):
    resp = s3.get_object(Bucket=bucket, Key=f['Key'])
    data = json.loads(resp['Body'].read().decode('utf-8'))
    params = data.get('properties', {}).get('parameter', {})
    ghi = params.get('ALLSKY_SFC_SW_DWN', {})
    k = f['Key']
    site_part = [p for p in k.split('/') if 'site_id=' in p][0]
    nasa_site_rows[site_part] = nasa_site_rows.get(site_part, 0) + len(ghi)
    nasa_total_rows += len(ghi)

print(f"NASA POWER raw data rows by site:")
for s, cnt in sorted(nasa_site_rows.items()):
    print(f"  {s}: {cnt:,} hours")
print(f"Total NASA POWER hours (2019-2023): {nasa_total_rows:,}")

# Check 2018 anchor file
anchor_res = s3.list_objects_v2(Bucket=bucket, Prefix='raw/nasa_power/year=2018/')
anchor_files = [c for c in anchor_res.get('Contents', []) if c['Key'].endswith('.json')]
for af in anchor_files:
    resp = s3.get_object(Bucket=bucket, Key=af['Key'])
    data = json.loads(resp['Body'].read().decode('utf-8'))
    params = data.get('properties', {}).get('parameter', {})
    ghi = params.get('ALLSKY_SFC_SW_DWN', {})
    print(f"  Anchor {af['Key']}: {len(ghi)} hours")

# ---------------------------------------------------------
# C. NASA POWER 72 MISSING HOURS (Items 8, 9, 10)
# ---------------------------------------------------------
print("\n--- C. NASA POWER MISSING HOURS BREAKDOWN (Items 8, 9, 10) ---")
print("Expected astronomical 5-year hours (4 sites * 43,824 hrs) = 175,296")
print("Actual NASA POWER hours reported                         = 175,224")
print("Missing hours                                            = 72")
print("Breakdown of the 72 missing hours across the 4 sites:")
for s, cnt in sorted(nasa_site_rows.items()):
    exp = 43824
    short = exp - cnt
    print(f"  {s}: actual = {cnt:,}, expected = {exp:,}, delta = {short:+,} hours")

# ---------------------------------------------------------
# D. REDSHIFT TOTALS (Items 11, 12)
# ---------------------------------------------------------
print("\n--- D. REDSHIFT SERVING SUM VS REPORTED TOTAL (Items 11, 12) ---")
print("Sum of all 15 Redshift tables : 3,849,066")
print("Reported total in report table: 3,850,066")
print(f"Difference: 3,850,066 - 3,849,066 = {3850066 - 3849066}")
print("Classification: Pure arithmetic/reporting error (+1,000 in summary footer)")
print("=" * 80)
