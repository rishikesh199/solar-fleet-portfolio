import boto3
import json

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

prefixes_to_check = [
    'raw/pvdaq/',
    'raw/nsrdb/',
    'raw/nasa_power/',
    'raw/eia/',
    'bronze/',
    'silver/',
    'gold/'
]

paginator = s3.get_paginator('list_objects_v2')

print(f"=== S3 INVENTORY AUDIT: s3://{bucket}/ ===")

inventory = {}

for pfx in prefixes_to_check:
    obj_count = 0
    total_bytes = 0
    earliest_mod = None
    latest_mod = None
    subprefixes = set()
    sample_keys = []
    
    # We paginate through the prefix
    for page in paginator.paginate(Bucket=bucket, Prefix=pfx):
        for o in page.get('Contents', []):
            k = o['Key']
            # skip scale-tests if somehow matched
            if 'scale-tests' in k:
                continue
            obj_count += 1
            sz = o['Size']
            total_bytes += sz
            lm = o['LastModified']
            if earliest_mod is None or lm < earliest_mod:
                earliest_mod = lm
            if latest_mod is None or lm > latest_mod:
                latest_mod = lm
            if len(sample_keys) < 5:
                sample_keys.append(k)
            # track partitions
            parts = k.replace(pfx, '').split('/')
            if len(parts) > 1:
                subprefixes.add(parts[0])

    inventory[pfx] = {
        'count': obj_count,
        'bytes': total_bytes,
        'earliest_mod': str(earliest_mod) if earliest_mod else None,
        'latest_mod': str(latest_mod) if latest_mod else None,
        'partitions': sorted(list(subprefixes)),
        'sample_keys': sample_keys
    }
    print(f"Prefix: {pfx}")
    print(f"  Count: {obj_count} objects | Bytes: {total_bytes:,} ({total_bytes/1024/1024:.2f} MB / {total_bytes/1024/1024/1024:.4f} GB)")
    print(f"  LastModified range: {earliest_mod} to {latest_mod}")
    print(f"  Top subprefixes/partitions ({len(subprefixes)}): {sorted(list(subprefixes))[:10]}")
    if sample_keys:
        print(f"  Sample key: {sample_keys[0]}")
    print()

# Save inventory summary to json
with open('s3_canonical_inventory.json', 'w') as f:
    json.dump(inventory, f, indent=2)
print("Saved s3_canonical_inventory.json")
