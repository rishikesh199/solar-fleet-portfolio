"""
Monitor 1 TB AWS Glue Benchmark JobRun jr_4b9f31bc6a98aa77eb7f3bf1c2d38d1d733cc5ecfd54f155c07fd1abb747333c
"""
import time
import json
from datetime import datetime, timezone
import boto3

glue = boto3.client('glue', region_name='us-east-1')
s3 = boto3.client('s3', region_name='us-east-1')

with open('stage3_1tb_launch_info.json', 'r') as f:
    info = json.load(f)

job_name = info['job_name']
run_id = info['job_run_id']
bench_id = info['benchmark_run_id']
bucket = info['data_lake_bucket']

print(f"Monitoring {job_name} ({run_id})...")

start_time = time.time()
last_state = None

while True:
    resp = glue.get_job_run(JobName=job_name, RunId=run_id)
    run = resp['JobRun']
    state = run.get('JobRunState')
    etime = run.get('ExecutionTime', 0)
    dpu_sec = run.get('DPUSeconds', 0.0)
    
    elapsed = int(time.time() - start_time)
    
    if state != last_state or elapsed % 60 == 0:
        print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] Elapsed: {elapsed}s | ExecTime: {etime}s | State: {state} | DPU-s: {dpu_sec:.1f}")
        last_state = state
        
    if state in ['SUCCEEDED', 'FAILED', 'STOPPED', 'TIMEOUT']:
        print(f"\nFINAL STATE REACHED: {state}")
        print(f"ExecutionTime: {etime} seconds")
        print(f"DPU-Seconds: {dpu_sec}")
        if state == 'FAILED':
            print(f"ErrorMessage: {run.get('ErrorMessage')}")
        break
        
    time.sleep(15)

with open('stage3_1tb_completed_run.json', 'w') as f:
    json.dump(run, f, indent=2, default=str)

print("Saved final run metadata to stage3_1tb_completed_run.json")
