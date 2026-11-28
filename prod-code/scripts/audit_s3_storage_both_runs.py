"""
Audit 1 & 2: S3 Storage Breakdown for Both 1 TB Benchmark Runs
"""
import boto3
import json

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'

runs = {
    'attempt_1_failed': 'scale-tests/run_stage3_1tb_20261102_042651_406a63/',
    'attempt_2_success': 'scale-tests/run_stage3_1tb_20261102_045046_e0102f/'
}

def analyze_prefix(prefix):
    paginator = s3.get_paginator('list_objects_v2')
    categories = {
        'raw_input': {'count': 0, 'bytes': 0, 'sources': {}},
        'bronze_delta': {'count': 0, 'bytes': 0, 'sources': {}},
        'silver_delta': {'count': 0, 'bytes': 0, 'sources': {}},
        'gold_delta': {'count': 0, 'bytes': 0, 'sources': {}},
        'manifests_and_metrics': {'count': 0, 'bytes': 0},
        'other': {'count': 0, 'bytes': 0}
    }
    
    total_objects = 0
    total_bytes = 0
    
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get('Contents', []):
            k = obj['Key']
            sz = obj['Size']
            total_objects += 1
            total_bytes += sz
            
            sub = k[len(prefix):]
            if sub.startswith('input/'):
                cat = categories['raw_input']
                cat['count'] += 1
                cat['bytes'] += sz
                parts = sub.split('/')
                src = parts[1] if len(parts) > 1 else 'unknown'
                if src not in cat['sources']:
                    cat['sources'][src] = {'count': 0, 'bytes': 0}
                cat['sources'][src]['count'] += 1
                cat['sources'][src]['bytes'] += sz
            elif sub.startswith('bronze/'):
                cat = categories['bronze_delta']
                cat['count'] += 1
                cat['bytes'] += sz
                parts = sub.split('/')
                src = parts[1] if len(parts) > 1 else 'unknown'
                if src not in cat['sources']:
                    cat['sources'][src] = {'count': 0, 'bytes': 0}
                cat['sources'][src]['count'] += 1
                cat['sources'][src]['bytes'] += sz
            elif sub.startswith('silver/'):
                cat = categories['silver_delta']
                cat['count'] += 1
                cat['bytes'] += sz
                parts = sub.split('/')
                src = parts[1] if len(parts) > 1 else 'unknown'
                if src not in cat['sources']:
                    cat['sources'][src] = {'count': 0, 'bytes': 0}
                cat['sources'][src]['count'] += 1
                cat['sources'][src]['bytes'] += sz
            elif sub.startswith('gold/'):
                cat = categories['gold_delta']
                cat['count'] += 1
                cat['bytes'] += sz
                parts = sub.split('/')
                src = parts[1] if len(parts) > 1 else 'unknown'
                if src not in cat['sources']:
                    cat['sources'][src] = {'count': 0, 'bytes': 0}
                cat['sources'][src]['count'] += 1
                cat['sources'][src]['bytes'] += sz
            elif sub.startswith('manifests/') or sub.startswith('output/'):
                cat = categories['manifests_and_metrics']
                cat['count'] += 1
                cat['bytes'] += sz
            else:
                cat = categories['other']
                cat['count'] += 1
                cat['bytes'] += sz
                
    return {
        'total_objects': total_objects,
        'total_bytes': total_bytes,
        'total_gb_si': round(total_bytes / (1000**3), 4),
        'total_gib': round(total_bytes / (1024**3), 4),
        'categories': categories
    }

print("Scanning S3 storage for both runs...")
results = {}
for name, pfx in runs.items():
    print(f"Scanning {name} ({pfx})...")
    results[name] = analyze_prefix(pfx)

# Also scan Spark logs
spark_log_pfx = 'scale-tests/spark-logs/'
print(f"Scanning {spark_log_pfx}...")
paginator = s3.get_paginator('list_objects_v2')
spark_log_stats = {'count': 0, 'bytes': 0, 'by_run': {}}
for page in paginator.paginate(Bucket=bucket, Prefix=spark_log_pfx):
    for obj in page.get('Contents', []):
        sz = obj['Size']
        k = obj['Key']
        spark_log_stats['count'] += 1
        spark_log_stats['bytes'] += sz
        parts = k[len(spark_log_pfx):].split('/')
        run_part = parts[0] if len(parts) > 1 else 'root'
        if run_part not in spark_log_stats['by_run']:
            spark_log_stats['by_run'][run_part] = {'count': 0, 'bytes': 0}
        spark_log_stats['by_run'][run_part]['count'] += 1
        spark_log_stats['by_run'][run_part]['bytes'] += sz

spark_log_stats['total_gb_si'] = round(spark_log_stats['bytes'] / (1000**3), 4)
spark_log_stats['total_gib'] = round(spark_log_stats['bytes'] / (1024**3), 4)
results['spark_logs'] = spark_log_stats

with open('s3_both_1tb_runs_audit.json', 'w') as f:
    json.dump(results, f, indent=2)

print("\nAudit completed and saved to s3_both_1tb_runs_audit.json")
