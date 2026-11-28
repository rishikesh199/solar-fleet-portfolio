"""
Inspect 1 TB Execution Metrics and Manifest from S3
"""
import boto3
import json

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'
run_id = 'stage3_1tb_20261102_045046_e0102f'
prefix = f'scale-tests/run_{run_id}/'

manifest_key = f'{prefix}manifests/s3_source_manifest.json'
m_obj = s3.get_object(Bucket=bucket, Key=manifest_key)
manifest = json.loads(m_obj['Body'].read().decode('utf-8'))

print('=== 1 TB S3 SOURCE MANIFEST ===')
print('Total Physical Bytes:', f"{manifest['total_physical_bytes']:,}")
print('Total Physical GB:   ', manifest['total_physical_gb'])
print('Total Physical GiB:  ', manifest['total_physical_gib'])
print('Total Physical Files:', manifest['total_physical_files'])
print('Threshold Met (>= 1 TB):', manifest['threshold_met'])
print('\nSource Distribution:')
for s, data in manifest['source_summary'].items():
    print(f"  {s:<12}: {data['bytes']:,} bytes ({data['gb']} GB) | Expected rows: {data['expected_rows']:,}")

metrics_key = f'{prefix}output/benchmark_stage3_1tb_metrics.json'
met_obj = s3.get_object(Bucket=bucket, Key=metrics_key)
metrics = json.loads(met_obj['Body'].read().decode('utf-8'))

print('\n=== 1 TB BENCHMARK EXECUTION METRICS ===')
print('Status:             ', metrics['status'])
print('Total Runtime (s):  ', metrics['total_runtime_sec'])
print('\nPhases:')
for p, p_data in metrics.get('phases', {}).items():
    print(f'  {p}: {p_data}')

print('\nVerification Gates:')
for g, res in metrics.get('verification_gates', {}).items():
    print(f'  {g}: {res}')

print('\nSilver PVDAQ Storage:')
for k, v in metrics.get('silver_pvdaq_storage', {}).items():
    print(f'  {k}: {v}')

with open('stage3_1tb_metrics_final.json', 'w') as f:
    json.dump(metrics, f, indent=2)

with open('stage3_1tb_manifest_final.json', 'w') as f:
    json.dump(manifest, f, indent=2)

print('\nSaved local copies to stage3_1tb_metrics_final.json and stage3_1tb_manifest_final.json')
