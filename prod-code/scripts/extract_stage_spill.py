import boto3
import json
import statistics

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'
log_key = 'scale-tests/spark-logs/spark-application-1793528790988'

print(f"Downloading Spark Event Log: s3://{bucket}/{log_key}...")
obj = s3.get_object(Bucket=bucket, Key=log_key)
lines = obj['Body'].read().decode('utf-8', errors='ignore').splitlines()
print(f"Total lines: {len(lines)}")

stages = {}

for line in lines:
    if not line.strip():
        continue
    try:
        ev = json.loads(line)
    except Exception:
        continue
    
    event_type = ev.get('Event')
    
    if event_type == 'SparkListenerStageSubmitted':
        s_info = ev.get('Stage Info', {})
        sid = s_info.get('Stage ID')
        stages[sid] = {
            'stage_id': sid,
            'stage_name': s_info.get('Stage Name', 'Unknown'),
            'num_tasks': s_info.get('Number of Tasks', 0),
            'submission_time': s_info.get('Submission Time', 0),
            'completion_time': 0,
            'memory_spill': 0,
            'disk_spill': 0,
            'shuffle_read_bytes': 0,
            'shuffle_write_bytes': 0,
            'input_bytes': 0,
            'output_bytes': 0,
            'task_durations': []
        }
        
    elif event_type == 'SparkListenerStageCompleted':
        s_info = ev.get('Stage Info', {})
        sid = s_info.get('Stage ID')
        if sid in stages:
            stages[sid]['completion_time'] = s_info.get('Completion Time', 0)
            
    elif event_type == 'SparkListenerTaskEnd':
        sid = ev.get('Stage ID')
        t_info = ev.get('Task Info', {})
        t_metrics = ev.get('Task Metrics', {})
        
        duration = t_info.get('Duration', 0)
        
        mem_spill = t_metrics.get('Memory Bytes Spilled', 0)
        disk_spill = t_metrics.get('Disk Bytes Spilled', 0)
        
        shuf_read = t_metrics.get('Shuffle Read Metrics', {}).get('Total Bytes Read', 0)
        shuf_write = t_metrics.get('Shuffle Write Metrics', {}).get('Shuffle Bytes Written', 0)
        inp_bytes = t_metrics.get('Input Metrics', {}).get('Bytes Read', 0)
        out_bytes = t_metrics.get('Output Metrics', {}).get('Bytes Written', 0)
        
        if sid not in stages:
            stages[sid] = {
                'stage_id': sid,
                'stage_name': 'Unknown',
                'num_tasks': 0,
                'submission_time': 0,
                'completion_time': 0,
                'memory_spill': 0,
                'disk_spill': 0,
                'shuffle_read_bytes': 0,
                'shuffle_write_bytes': 0,
                'input_bytes': 0,
                'output_bytes': 0,
                'task_durations': []
            }
            
        stages[sid]['memory_spill'] += mem_spill
        stages[sid]['disk_spill'] += disk_spill
        stages[sid]['shuffle_read_bytes'] += shuf_read
        stages[sid]['shuffle_write_bytes'] += shuf_write
        stages[sid]['input_bytes'] += inp_bytes
        stages[sid]['output_bytes'] += out_bytes
        stages[sid]['task_durations'].append(duration)

print("\n" + "="*175)
print(f"{'Stage':<6} | {'Tasks':<6} | {'Stage Name':<42} | {'Duration(s)':<11} | {'Mem Spill(GB)':<13} | {'Disk Spill(GB)':<14} | {'ShufRead(GB)':<12} | {'ShufWrite(GB)':<13} | {'MaxTask(s)':<10} | {'P50(ms)':<8} | {'P95(s)':<8}")
print("="*175)

spill_stages = []
total_mem = 0
total_disk = 0

for sid in sorted(stages.keys()):
    st = stages[sid]
    durations = sorted(st['task_durations'])
    num_t = len(durations)
    if num_t > 0:
        p50 = statistics.median(durations)
        p75 = durations[int(num_t * 0.75)]
        p90 = durations[int(num_t * 0.90)]
        p95 = durations[int(num_t * 0.95)]
        p99 = durations[int(num_t * 0.99)]
        max_t = max(durations)
    else:
        p50 = p75 = p90 = p95 = p99 = max_t = 0
        
    s_dur = (st['completion_time'] - st['submission_time']) / 1000.0 if st['completion_time'] > st['submission_time'] else 0
    
    mem_spill_gb = st['memory_spill'] / (1024**3)
    disk_spill_gb = st['disk_spill'] / (1024**3)
    shuf_read_gb = st['shuffle_read_bytes'] / (1024**3)
    shuf_write_gb = st['shuffle_write_bytes'] / (1024**3)
    
    total_mem += st['memory_spill']
    total_disk += st['disk_spill']
    
    if mem_spill_gb > 0 or max_t > 15000:
        print(f"{sid:<6} | {num_t:<6} | {st['stage_name'][:42]:<42} | {s_dur:<11.2f} | {mem_spill_gb:<13.2f} | {disk_spill_gb:<14.2f} | {shuf_read_gb:<12.2f} | {shuf_write_gb:<13.2f} | {max_t/1000.0:<10.2f} | {p50:<8.1f} | {p95/1000.0:<8.2f}")
        print(f"   --> Detail: P50={p50:.1f}ms, P75={p75:.1f}ms, P90={p90:.1f}ms, P95={p95/1000.0:.2f}s, P99={p99/1000.0:.2f}s, Max={max_t/1000.0:.2f}s")
        spill_stages.append({
            'stage_id': sid,
            'stage_name': st['stage_name'],
            'num_tasks': num_t,
            'duration_sec': round(s_dur, 2),
            'mem_spill_gb': round(mem_spill_gb, 2),
            'disk_spill_gb': round(disk_spill_gb, 2),
            'shuf_read_gb': round(shuf_read_gb, 2),
            'shuf_write_gb': round(shuf_write_gb, 2),
            'p50_ms': round(p50, 1),
            'p75_ms': round(p75, 1),
            'p90_ms': round(p90, 1),
            'p95_sec': round(p95 / 1000.0, 2),
            'p99_sec': round(p99 / 1000.0, 2),
            'max_task_sec': round(max_t / 1000.0, 2),
        })

print("="*175)
print(f"TOTAL SPILL ACROSS ALL STAGES: Memory Spill = {total_mem/(1024**3):.2f} GB | Disk Spill = {total_disk/(1024**3):.2f} GB")

with open('stage_spill_breakdown_100gb.json', 'w') as f:
    json.dump(spill_stages, f, indent=2)
print("Saved stage_spill_breakdown_100gb.json successfully.")
