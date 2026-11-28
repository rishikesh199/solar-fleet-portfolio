import boto3
import json

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

key = 'scale-tests/run_stage2_100gb_20261101_102600_83e2da/manifests/s3_source_manifest.json'
obj = s3.get_object(Bucket=bucket, Key=key)
manifest = json.loads(obj['Body'].read().decode('utf-8'))

print("=== 100 GB Empirically Measured Manifest ===")
total_bytes = manifest['total_physical_bytes']
total_files = manifest['total_physical_files']
dist = manifest['source_byte_distribution']

print("Total Physical Bytes: " + str(total_bytes) + f" ({total_bytes / (1000**3):.4f} GB / {total_bytes / (1024**3):.4f} GiB)")
print("Total Physical Files: " + str(total_files))

# 100 GB row counts
rows = {
    'pvdaq': 595_000_000,
    'nsrdb': 170_000_000,
    'nasa_power': 68_000_000,
    'eia': 17_000_000,
}

print("\n--- Source-Specific Data Density (Bytes Per Record) ---")
print(f"{'Source':<12} | {'Rows':<12} | {'Physical Bytes':<16} | {'Bytes/Row':<12} | {'Byte Share':<10} | {'Row Share':<10}")
print("-" * 85)

source_density = {}
for src in ['pvdaq', 'nsrdb', 'nasa_power', 'eia']:
    b = dist[src]
    r = rows[src]
    density = b / r
    byte_share = (b / total_bytes) * 100.0
    row_share = (r / 850_000_000) * 100.0
    source_density[src] = density
    print(f"{src:<12} | {r:<12,d} | {b:<16,d} | {density:<12.4f} | {byte_share:<9.2f}% | {row_share:<9.2f}%")

print("-" * 85)
overall_density = total_bytes / 850_000_000
print(f"{'OVERALL':<12} | {850000000:<12,d} | {total_bytes:<16,d} | {overall_density:<12.4f} | 100.00%    | 100.00%   ")

with open('source_density_100gb.json', 'w') as f:
    json.dump({
        'total_bytes': total_bytes,
        'total_rows': 850_000_000,
        'overall_bytes_per_row': overall_density,
        'source_density': source_density,
        'source_bytes': dist,
        'source_rows': rows
    }, f, indent=2)

print("\nSaved source_density_100gb.json successfully.")
