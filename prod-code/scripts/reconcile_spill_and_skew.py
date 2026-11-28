import boto3
import json
from collections import defaultdict

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'
log_key = 'scale-tests/spark-logs/spark-application-1793528790988'

print("Downloading event log to reconcile spill across ALL stages and task attempts...")
obj = s3.get_object(Bucket=bucket, Key=log_key)
lines = obj['Body'].read().decode('utf-8', errors='ignore').splitlines()

stage_spill = defaultdict(lambda: {'mem': 0, 'disk': 0, 'tasks': 0, 'attempts': 0, 'name': ''})
stage_names = {}
task_attempts = defaultdict(list)
total_mem_tasks = 0
total_disk_tasks = 0

for line in lines:
    if not line.strip():
        continue
    try:
        ev = json.loads(line)
    except Exception:
        continue
        
    etype = ev.get('Event')
    if etype == 'SparkListenerStageSubmitted':
        sinfo = ev.get('Stage Info', {})
        sid = sinfo.get('Stage ID')
        stage_names[sid] = sinfo.get('Stage Name', 'Unknown')
        
    elif etype == 'SparkListenerTaskEnd':
        sid = ev.get('Stage ID')
        tinfo = ev.get('Task Info', {})
        tmet = ev.get('Task Metrics', {})
        
        mem = tmet.get('Memory Bytes Spilled', 0)
        disk = tmet.get('Disk Bytes Spilled', 0)
        
        total_mem_tasks += mem
        total_disk_tasks += disk
        
        stage_spill[sid]['mem'] += mem
        stage_spill[sid]['disk'] += disk
        stage_spill[sid]['tasks'] += 1
        stage_spill[sid]['name'] = stage_names.get(sid, stage_spill[sid]['name'])
        
        t_index = tinfo.get('Index')
        t_attempt = tinfo.get('Attempt', 0)
        task_attempts[(sid, t_index)].append({
            'attempt': t_attempt,
            'mem': mem,
            'disk': disk,
            'failed': tinfo.get('Failed', False),
            'duration': tinfo.get('Finish Time', 0) - tinfo.get('Launch Time', 0)
        })

print("\n=== All Stages with Non-Zero Spill in 100 GB Event Log ===")
print(f"{'Stage ID':<10} | {'Tasks':<8} | {'Stage Name':<45} | {'Memory Spill (GB)':<20} | {'Disk Spill (GB)':<20}")
print("-" * 115)

for sid, data in sorted(stage_spill.items()):
    if data['mem'] > 0 or data['disk'] > 0:
        mem_gb = data['mem'] / (1024**3)
        disk_gb = data['disk'] / (1024**3)
        print(f"{sid:<10} | {data['tasks']:<8} | {data['name'][:45]:<45} | {mem_gb:<20.4f} | {disk_gb:<20.4f}")

print("-" * 115)
print(f"Total from Task Metrics Sum:  Memory = {total_mem_tasks/(1024**3):.4f} GB ({total_mem_tasks} bytes) | Disk = {total_disk_tasks/(1024**3):.4f} GB ({total_disk_tasks} bytes)")

# Check for retries / multiple attempts
retries = {k: v for k, v in task_attempts.items() if len(v) > 1}
print(f"\nTotal tasks with multiple attempts / retries: {len(retries)}")
for (sid, t_idx), atts in retries.items():
    print(f"  Stage {sid}, Task {t_idx}: {len(atts)} attempts: {atts}")

# Check Stage 54 durations and stage-specific skew
s54_tasks = [v for k, v in task_attempts.items() if k[0] == 54]
s54_durs = [a['duration'] for t in s54_tasks for a in t]
s54_durs.sort()

import statistics
p50 = statistics.median(s54_durs)
p75 = s54_durs[int(len(s54_durs)*0.75)]
p90 = s54_durs[int(len(s54_durs)*0.90)]
p95 = s54_durs[int(len(s54_durs)*0.95)]
p99 = s54_durs[int(len(s54_durs)*0.99)]
max_d = max(s54_durs)
min_d = min(s54_durs)

print("\n=== Stage 54 Specific Duration & Skew Analysis ===")
print(f"Min Duration:    {min_d/1000.0:.2f} s ({min_d} ms)")
print(f"P50 Duration:    {p50/1000.0:.2f} s ({p50} ms)")
print(f"P75 Duration:    {p75/1000.0:.2f} s ({p75} ms)")
print(f"P90 Duration:    {p90/1000.0:.2f} s ({p90} ms)")
print(f"P95 Duration:    {p95/1000.0:.2f} s ({p95} ms)")
print(f"P99 Duration:    {p99/1000.0:.2f} s ({p99} ms)")
print(f"Max Duration:    {max_d/1000.0:.2f} s ({max_d} ms)")
print(f"Stage 54 Skew Ratio (Max / P50): {max_d / p50:.4f}")
print(f"Stage 54 Skew Ratio (Max / Min): {max_d / min_d:.4f}")
