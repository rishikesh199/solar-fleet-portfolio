"""
Display S3 Storage Audit
"""
import json

with open('s3_both_1tb_runs_audit.json', 'r') as f:
    d = json.load(f)

grand_total_bytes = 0
grand_total_objects = 0

for run_key in ['attempt_1_failed', 'attempt_2_success']:
    r = d[run_key]
    grand_total_bytes += r['total_bytes']
    grand_total_objects += r['total_objects']
    print(f"=== {run_key.upper()} ===")
    print(f"Total Objects: {r['total_objects']} | Total Bytes: {r['total_bytes']:,} ({r['total_gb_si']} GB / {r['total_gib']} GiB)")
    for cat_name, cat in r['categories'].items():
        if cat['count'] > 0:
            print(f"  {cat_name:<22}: {cat['count']} objs, {cat['bytes']:,} bytes ({round(cat['bytes']/(1000**3), 3)} GB / {round(cat['bytes']/(1024**3), 3)} GiB)")
            if 'sources' in cat and cat['sources']:
                for s, s_data in cat['sources'].items():
                    print(f"    - {s:<12}: {s_data['count']} objs, {s_data['bytes']:,} bytes ({round(s_data['bytes']/(1000**3), 3)} GB)")

print("\n=== SPARK LOGS ===")
sl = d['spark_logs']
grand_total_bytes += sl['bytes']
grand_total_objects += sl['count']
print(f"Spark Logs Total: {sl['count']} objs, {sl['bytes']:,} bytes ({sl['total_gb_si']} GB / {sl['total_gib']} GiB)")
for r_name, r_data in sl['by_run'].items():
    print(f"  {r_name}: {r_data['count']} objs, {r_data['bytes']:,} bytes ({round(r_data['bytes']/(1000**3), 3)} GB)")

print("\n=== COMBINED S3 STORAGE ACROSS BOTH 1 TB ATTEMPTS ===")
print(f"Grand Total Objects: {grand_total_objects:,}")
print(f"Grand Total Bytes:   {grand_total_bytes:,} bytes")
print(f"Grand Total Volume:  {round(grand_total_bytes/(1000**3), 4)} GB (SI) / {round(grand_total_bytes/(1024**3), 4)} GiB")
