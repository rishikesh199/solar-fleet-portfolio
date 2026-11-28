import boto3
from botocore import UNSIGNED
from botocore.config import Config
import csv
import io
import json

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))
bucket = 'oedi-data-lake'

obj = s3.get_object(Bucket=bucket, Key='pvdaq/csv/systems_20250729.csv')
content = obj['Body'].read().decode('utf-8')
reader = csv.DictReader(io.StringIO(content))
rows = list(reader)

total_records = 0
total_size_mb = 0.0
system_ids = []
qa_statuses = {}
sensor_channels_all = set()
year_min = 9999
year_max = 0

our_sites = {'10', '1202', '1275', '2105'}
our_site_info = {}

for r in rows:
    sid = r.get('system_id', '').strip()
    if not sid:
        continue
    system_ids.append(sid)
    
    # check our project sites
    if sid in our_sites:
        our_site_info[sid] = r
        
    num_rec = r.get('number_records', '').strip()
    if num_rec.isdigit():
        total_records += int(num_rec)
        
    sz = r.get('dataset_size_mb', '').strip()
    try:
        total_size_mb += float(sz)
    except:
        pass
        
    qa = r.get('qa_status', '').strip()
    qa_statuses[qa] = qa_statuses.get(qa, 0) + 1
    
    chans = r.get('available_sensor_channels', '').split(';')
    for c in chans:
        if c.strip():
            sensor_channels_all.add(c.strip())
            
    first_ts = r.get('first_timestamp', '').strip()
    last_ts = r.get('last_timestamp', '').strip()
    if len(first_ts) >= 4 and first_ts[:4].isdigit():
        y = int(first_ts[:4])
        if 1990 <= y <= 2030 and y < year_min:
            year_min = y
    if len(last_ts) >= 4 and last_ts[:4].isdigit():
        y = int(last_ts[:4])
        if 1990 <= y <= 2030 and y > year_max:
            year_max = y

print(f"Total Valid Systems in OEDI catalog: {len(system_ids)}")
print(f"Total Records across all systems: {total_records:,}")
print(f"Total Size: {total_size_mb:,.2f} MB ({total_size_mb / 1024:,.2f} GB / {total_size_mb / 1024 / 1024:,.2f} TB)")
print(f"Overall Earliest Year: {year_min}, Latest Year: {year_max}")
print(f"QA Status breakdown: {qa_statuses}")
print(f"Distinct sensor channels detected ({len(sensor_channels_all)}):", sorted(list(sensor_channels_all))[:30])

print("\n--- Project Baseline Sites in OEDI ---")
for sid, info in our_site_info.items():
    print(f"System {sid}:")
    print(f"  Name: {info.get('system_public_name')}")
    print(f"  Location: {info.get('site_location')}")
    print(f"  Coordinates: Lat {info.get('latitude')}, Lon {info.get('longitude')}")
    print(f"  Capacity: {info.get('dc_capacity_kW')} kW")
    print(f"  First TS: {info.get('first_timestamp')}, Last TS: {info.get('last_timestamp')}")
    print(f"  Records: {info.get('number_records')}, Size: {info.get('dataset_size_mb')} MB")
    print(f"  Sensors: {info.get('available_sensor_channels')}")
    print(f"  QA Status: {info.get('qa_status')}")
