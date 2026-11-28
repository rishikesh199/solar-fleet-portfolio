import boto3
from datetime import datetime

glue = boto3.client('glue', region_name='us-east-1')

jobs_resp = glue.get_jobs()
jobs = [j['Name'] for j in jobs_resp.get('Jobs', []) if 'solar-fleet' in j['Name']]

print(f"Auditing job runs across {len(jobs)} Glue jobs...")
print("=" * 135)
print(f"{'Job Name':<38} | {'JobRunId':<34} | {'Status':<10} | {'ExecTime(s)':<11} | {'DPU-Seconds':<14} | {'Billed Cost ($)':<15}")
print("=" * 135)

total_dpu_seconds = 0.0
total_compute_cost = 0.0
run_history = []

for jname in sorted(jobs):
    try:
        runs = glue.get_job_runs(JobName=jname).get('JobRuns', [])
        for r in runs:
            rid = r.get('Id')
            status = r.get('JobRunState')
            etime = r.get('ExecutionTime', 0)
            dpu_sec = r.get('DPUSeconds', 0.0)
            cost = (dpu_sec / 3600.0) * 0.44
            
            total_dpu_seconds += dpu_sec
            total_compute_cost += cost
            
            print(f"{jname:<38} | {rid:<34} | {status:<10} | {etime:<11} | {dpu_sec:<14.1f} | ${cost:<14.4f}")
            run_history.append({
                'job_name': jname,
                'run_id': rid,
                'status': status,
                'execution_time_sec': etime,
                'dpu_seconds': dpu_sec,
                'compute_cost': cost,
                'started_on': r.get('StartedOn', datetime.now()).isoformat() if r.get('StartedOn') else None,
            })
    except Exception as e:
        print(f"Error querying {jname}: {e}")

print("=" * 135)
print(f"TOTAL BILLED GLUE COMPUTE SPEND: {total_dpu_seconds:,.1f} DPU-seconds = ${total_compute_cost:.4f}")

import json
with open('glue_billing_reconciliation.json', 'w') as f:
    json.dump({
        'total_dpu_seconds': total_dpu_seconds,
        'total_compute_cost': round(total_compute_cost, 4),
        'run_count': len(run_history),
        'runs': run_history
    }, f, indent=2)

print("Saved glue_billing_reconciliation.json successfully.")
