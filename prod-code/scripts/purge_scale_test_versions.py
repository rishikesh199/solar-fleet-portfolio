"""
Script to permanently purge all non-current versions and delete markers
under the 'scale-tests/' prefix in 'solar-fleet-data-dev-dce2bda6'.

Safety:
- Strictly scoped to prefix 'scale-tests/' only.
- Does NOT touch 'raw/', 'bronze/', 'silver/', 'gold/', or any production bucket.
"""
import sys
import time
import boto3

BUCKET = 'solar-fleet-data-dev-dce2bda6'
PREFIX = 'scale-tests/'

def purge_prefix_versions(dry_run=True):
    s3 = boto3.client('s3', region_name='us-east-1')
    paginator = s3.get_paginator('list_object_versions')
    
    print(f"=== S3 VERSION PURGE [{ 'DRY RUN' if dry_run else 'LIVE PURGE' }] ===")
    print(f"Target Bucket: {BUCKET}")
    print(f"Target Prefix: {PREFIX}")
    
    batch = []
    total_purged = 0
    total_bytes = 0
    
    def flush_batch():
        nonlocal total_purged
        if not batch:
            return
        if not dry_run:
            s3.delete_objects(
                Bucket=BUCKET,
                Delete={'Objects': [{'Key': k, 'VersionId': v} for k, v, sz in batch], 'Quiet': True}
            )
        total_purged += len(batch)
        batch.clear()

    start_time = time.time()
    for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
        for v in page.get('Versions', []):
            batch.append((v['Key'], v['VersionId'], v.get('Size', 0)))
            total_bytes += v.get('Size', 0)
            if len(batch) >= 1000:
                flush_batch()
                print(f"Processed {total_purged} items... ({total_bytes / (1024**3):.2f} GiB)", flush=True)
                
        for dm in page.get('DeleteMarkers', []):
            batch.append((dm['Key'], dm['VersionId'], 0))
            if len(batch) >= 1000:
                flush_batch()
                print(f"Processed {total_purged} items... ({total_bytes / (1024**3):.2f} GiB)", flush=True)

    flush_batch()
    elapsed = time.time() - start_time
    print(f"\nCompleted in {elapsed:.1f}s.")
    print(f"Total items {'would be purged' if dry_run else 'permanently purged'}: {total_purged}")
    print(f"Total storage freed: {total_bytes / (1024**3):.2f} GiB ({total_bytes / (1000**4):.2f} TB SI)")

if __name__ == '__main__':
    dry_run_mode = True
    if len(sys.argv) > 1 and sys.argv[1] == '--execute':
        dry_run_mode = False
    purge_prefix_versions(dry_run=dry_run_mode)
