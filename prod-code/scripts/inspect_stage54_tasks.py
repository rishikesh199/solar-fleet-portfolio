import json

log_file = 'temp_spark_log.json.5abDeE9C' # or read from S3
# Let's inspect 5 tasks of Stage 54 from S3
import boto3
s3 = boto3.client('s3', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'
log_key = 'scale-tests/spark-logs/spark-application-1793528790988'
obj = s3.get_object(Bucket=bucket, Key=log_key)
lines = obj['Body'].read().decode('utf-8', errors='ignore').splitlines()

s54_tasks = []
for line in lines:
    if 'SparkListenerTaskEnd' in line and '"Stage ID":54' in line:
        ev = json.loads(line)
        t_info = ev.get('Task Info', {})
        t_met = ev.get('Task Metrics', {})
        dur = t_info.get('Finish Time', 0) - t_info.get('Launch Time', 0)
        s54_tasks.append({
            'index': t_info.get('Index'),
            'duration_ms': dur,
            'duration_sec': round(dur / 1000.0, 2),
            'mem_spill_mb': round(t_met.get('Memory Bytes Spilled', 0) / (1024**2), 2),
            'disk_spill_mb': round(t_met.get('Disk Bytes Spilled', 0) / (1024**2), 2),
            'records_written': t_met.get('Output Metrics', {}).get('Records Written', 0),
            'bytes_written_mb': round(t_met.get('Output Metrics', {}).get('Bytes Written', 0) / (1024**2), 2)
        })

print(f"Total tasks in Stage 54: {len(s54_tasks)}")
print(f"{'Task Index':<12} | {'Duration (s)':<14} | {'Mem Spill (MB)':<16} | {'Disk Spill (MB)':<16} | {'Bytes Written (MB)':<20} | {'Records Written':<16}")
print("-" * 105)
for t in s54_tasks[:10]:
    print(f"{t['index']:<12} | {t['duration_sec']:<14.2f} | {t['mem_spill_mb']:<16.2f} | {t['disk_spill_mb']:<16.2f} | {t['bytes_written_mb']:<20.2f} | {t['records_written']:<16,d}")

durs = [t['duration_ms'] for t in s54_tasks]
durs.sort()
print("-" * 105)
import statistics
print(f"P50 Task Duration: {statistics.median(durs)/1000.0:.2f} s")
print(f"P75 Task Duration: {durs[int(len(durs)*0.75)]/1000.0:.2f} s")
print(f"P90 Task Duration: {durs[int(len(durs)*0.90)]/1000.0:.2f} s")
print(f"P95 Task Duration: {durs[int(len(durs)*0.95)]/1000.0:.2f} s")
print(f"P99 Task Duration: {durs[int(len(durs)*0.99)]/1000.0:.2f} s")
print(f"Max Task Duration: {max(durs)/1000.0:.2f} s")
print(f"Min Task Duration: {min(durs)/1000.0:.2f} s")
