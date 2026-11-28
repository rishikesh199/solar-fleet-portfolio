"""
Analyze 1 TB Spark Event Log from S3
"""
import boto3
import json
import gzip
import io

s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'
log_key = 'scale-tests/spark-logs/run_stage3_1tb_20261102_045046_e0102f/spark-application-1793595067194'

print(f"Streaming Spark event log from s3://{bucket}/{log_key}...")
resp = s3.get_object(Bucket=bucket, Key=log_key)
body = resp['Body']

tasks_completed = 0
tasks_failed = 0
total_memory_spill = 0
total_disk_spill = 0
total_shuffle_read = 0
total_shuffle_write = 0
total_executor_run_time = 0
total_jvm_gc_time = 0

stage_spill = {}
task_durations = []

for line in body.iter_lines():
    if not line:
        continue
    try:
        event = json.loads(line.decode('utf-8'))
        ename = event.get('Event')
        
        if ename == 'SparkListenerTaskEnd':
            tasks_completed += 1
            reason = event.get('Task End Reason', {}).get('Reason')
            if reason != 'Success':
                tasks_failed += 1
            
            tinfo = event.get('Task Info', {})
            duration = tinfo.get('Duration', 0)
            if duration:
                task_durations.append(duration)
                
            tmetrics = event.get('Task Metrics', {})
            if tmetrics:
                m_spill = tmetrics.get('Memory Bytes Spilled', 0)
                d_spill = tmetrics.get('Disk Bytes Spilled', 0)
                exec_run = tmetrics.get('Executor Run Time', 0)
                gc_time = tmetrics.get('JVM GC Time', 0)
                
                total_memory_spill += m_spill
                total_disk_spill += d_spill
                total_executor_run_time += exec_run
                total_jvm_gc_time += gc_time
                
                sread = tmetrics.get('Shuffle Read Metrics', {}).get('Total Bytes Read', 0)
                swrite = tmetrics.get('Shuffle Write Metrics', {}).get('Shuffle Bytes Written', 0)
                total_shuffle_read += sread
                total_shuffle_write += swrite
                
                sid = event.get('Stage ID')
                if sid is not None:
                    if sid not in stage_spill:
                        stage_spill[sid] = {'tasks': 0, 'mem_spill': 0, 'disk_spill': 0, 'duration': 0, 'shuffle_write': 0}
                    stage_spill[sid]['tasks'] += 1
                    stage_spill[sid]['mem_spill'] += m_spill
                    stage_spill[sid]['disk_spill'] += d_spill
                    stage_spill[sid]['shuffle_write'] += swrite
                    stage_spill[sid]['duration'] += duration
                    
    except Exception:
        pass

task_durations.sort()
p50 = task_durations[len(task_durations)//2] if task_durations else 0
p90 = task_durations[int(len(task_durations)*0.9)] if task_durations else 0
p95 = task_durations[int(len(task_durations)*0.95)] if task_durations else 0
p99 = task_durations[int(len(task_durations)*0.99)] if task_durations else 0
max_dur = task_durations[-1] if task_durations else 0
min_dur = task_durations[0] if task_durations else 0

result = {
    'tasks_completed': tasks_completed,
    'tasks_failed': tasks_failed,
    'total_memory_spill_bytes': total_memory_spill,
    'total_memory_spill_gb_si': round(total_memory_spill / (1000**3), 2),
    'total_memory_spill_gib': round(total_memory_spill / (1024**3), 2),
    'total_disk_spill_bytes': total_disk_spill,
    'total_disk_spill_gb_si': round(total_disk_spill / (1000**3), 2),
    'total_disk_spill_gib': round(total_disk_spill / (1024**3), 2),
    'total_shuffle_read_gb': round(total_shuffle_read / (1000**3), 2),
    'total_shuffle_write_gb': round(total_shuffle_write / (1000**3), 2),
    'total_executor_runtime_sec': round(total_executor_run_time / 1000.0, 2),
    'total_jvm_gc_time_sec': round(total_jvm_gc_time / 1000.0, 2),
    'gc_overhead_pct': round((total_jvm_gc_time / total_executor_run_time) * 100, 2) if total_executor_run_time else 0.0,
    'task_duration_ms': {
        'min': min_dur,
        'p50': p50,
        'p90': p90,
        'p95': p95,
        'p99': p99,
        'max': max_dur,
        'skew_ratio_max_p50': round(max_dur / p50, 2) if p50 else 0.0,
    },
    'stages_with_spill': {
        sid: {
            'tasks': d['tasks'],
            'mem_spill_gb': round(d['mem_spill'] / (1000**3), 2),
            'disk_spill_gb': round(d['disk_spill'] / (1000**3), 2),
            'shuffle_write_gb': round(d['shuffle_write'] / (1000**3), 2),
        }
        for sid, d in stage_spill.items() if d['mem_spill'] > 0 or d['disk_spill'] > 0
    }
}

print(json.dumps(result, indent=2))

with open('stage3_1tb_spark_metrics.json', 'w') as f:
    json.dump(result, f, indent=2)

print("\nSaved parsed metrics to stage3_1tb_spark_metrics.json")
