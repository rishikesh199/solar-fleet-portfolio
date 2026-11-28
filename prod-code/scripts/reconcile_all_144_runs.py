"""
Audit 3: Complete Glue JobRuns Reconciliation across all 18 jobs
"""
import boto3
import json

glue = boto3.client('glue', region_name='us-east-1')

jobs_resp = glue.get_jobs()
jobs = [j['Name'] for j in jobs_resp.get('Jobs', []) if 'solar-fleet' in j['Name']]

all_runs = []
job_summary = {}

total_reported_dpu_seconds = 0.0
total_calculated_dpu_seconds = 0.0

for jname in sorted(jobs):
    token = None
    job_runs = []
    while True:
        if token:
            resp = glue.get_job_runs(JobName=jname, NextToken=token)
        else:
            resp = glue.get_job_runs(JobName=jname)
        runs = resp.get('JobRuns', [])
        job_runs.extend(runs)
        token = resp.get('NextToken')
        if not token:
            break
            
    job_summary[jname] = len(job_runs)
    
    for r in job_runs:
        rid = r.get('Id')
        st = r.get('JobRunState')
        etime = r.get('ExecutionTime', 0)
        dpu_sec = r.get('DPUSeconds')
        wtype = r.get('WorkerType', 'Standard')
        nworkers = r.get('NumberOfWorkers', r.get('AllocatedCapacity', 2))
        
        # In AWS Glue, DPU allocation:
        # G.1X: 1 DPU per worker
        # G.2X: 2 DPUs per worker
        # Standard: 1 DPU per worker (AllocatedCapacity)
        dpus_allocated = nworkers * 2 if wtype == 'G.2X' else nworkers
        calc_dpu_sec = float(etime * dpus_allocated)
        
        actual_dpu_sec = float(dpu_sec) if dpu_sec is not None else calc_dpu_sec
        
        # AWS pricing: G-series = $0.44/DPU-hr
        cost = (actual_dpu_sec / 3600.0) * 0.44
        
        total_reported_dpu_seconds += actual_dpu_sec
        total_calculated_dpu_seconds += calc_dpu_sec
        
        all_runs.append({
            'job_name': jname,
            'run_id': rid,
            'state': st,
            'worker_type': wtype,
            'num_workers': nworkers,
            'dpus_allocated': dpus_allocated,
            'execution_time_sec': etime,
            'aws_reported_dpu_seconds': dpu_sec,
            'effective_dpu_seconds': actual_dpu_sec,
            'cost_usd': round(cost, 4),
            'started_on': str(r.get('StartedOn'))
        })

print(f"Total Glue Jobs: {len(jobs)}")
print(f"Total Unique JobRuns: {len(all_runs)}")
print(f"Total AWS-Reported DPU-Seconds: {total_reported_dpu_seconds:,.1f}")
print(f"Total Calculated DPU-Seconds:   {total_calculated_dpu_seconds:,.1f}")
total_compute_cost = (total_reported_dpu_seconds / 3600.0) * 0.44
print(f"Total Billed Compute Cost: ${total_compute_cost:.4f}")

# Group by category
bench_jobs = [
    'solar-fleet-benchmark-stage1-dev',
    'solar-fleet-benchmark-stage2-100gb-dev',
    'solar-fleet-benchmark-stage3-1tb-dev',
    'solar-fleet-test-idempotency-dev',
    'solar-fleet-benchmark-remediation-dev'
]

bench_runs = [r for r in all_runs if r['job_name'] in bench_jobs]
mod_runs = [r for r in all_runs if r['job_name'] not in bench_jobs]

bench_dpus = sum(r['effective_dpu_seconds'] for r in bench_runs)
bench_cost = sum(r['cost_usd'] for r in bench_runs)
mod_dpus = sum(r['effective_dpu_seconds'] for r in mod_runs)
mod_cost = sum(r['cost_usd'] for r in mod_runs)

print(f"\nBenchmark Runs ({len(bench_runs)}): {bench_dpus:,.1f} DPU-s | ${bench_cost:.4f}")
for r in bench_runs:
    print(f"  {r['job_name']:<40} | {r['run_id']} | {r['state']:<9} | {r['execution_time_sec']}s | {r['effective_dpu_seconds']} DPU-s | ${r['cost_usd']:.4f}")

print(f"\nModular Pipeline Runs ({len(mod_runs)}): {mod_dpus:,.1f} DPU-s | ${mod_cost:.4f}")

with open('all_144_glue_runs_reconciled.json', 'w') as f:
    json.dump({
        'total_jobs': len(jobs),
        'total_runs': len(all_runs),
        'total_dpu_seconds': total_reported_dpu_seconds,
        'total_compute_cost': round(total_compute_cost, 4),
        'benchmark_runs': bench_runs,
        'all_runs': all_runs
    }, f, indent=2)

print("\nSaved all_144_glue_runs_reconciled.json successfully.")
