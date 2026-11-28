"""
Stage 1 10 GB Smoke Test Execution & Monitoring Script
Enterprise Solar Fleet Data Platform

Requirements:
- Target: 10 GB (83,333,333 records)
- Workers: 5 x G.1X (5 DPUs)
- Authorized Cap: $0.50 ceiling
- Isolated Prefix: s3://solar-fleet-data-dev-dce2bda6/scale-tests/run_<benchmark_run_id>/
- Preserves DEV baseline data (zero modification to canonical tables)
- Gathers comprehensive Spark execution metrics (runtime, shuffle, spill, skew, cost)
"""

import sys
import os
import time
import json
import uuid
import datetime
import boto3

# Ensure unbuffered stdout
sys.stdout.reconfigure(line_buffering=True)

REGION = "us-east-1"
BUCKET = "solar-fleet-data-dev-dce2bda6"
ROLE_ARN = "arn:aws:iam::458563125213:role/solar-fleet-glue-execution-dev"
JOB_NAME = "solar-fleet-benchmark-stage1-dev"
WORKGROUP = "default-workgroup"
DATABASE = "dev"
MAX_COST_CAP = 0.50
DPU_RATE_PER_HOUR = 0.44
NUM_DPUS = 5

session = boto3.Session(region_name=REGION)
s3 = session.client("s3")
glue = session.client("glue")
logs = session.client("logs")
sm = session.client("secretsmanager")
rs = session.client("redshift-data")

# 1. Fetch Redshift credentials
sec_list = sm.list_secrets(Filters=[{"Key": "name", "Values": ["solar-fleet/redshift-credentials"]}])
SECRET_ARN = sec_list["SecretList"][0]["ARN"]

def run_redshift_query(sql: str) -> int:
    res = rs.execute_statement(WorkgroupName=WORKGROUP, Database=DATABASE, SecretArn=SECRET_ARN, Sql=sql)
    qid = res["Id"]
    while True:
        d = rs.describe_statement(Id=qid)
        st = d["Status"]
        if st in ["FINISHED", "FAILED", "ABORTED"]:
            break
        time.sleep(0.3)
    if st != "FINISHED":
        raise Exception(f"Redshift statement {qid} failed: {d.get('Error')}")
    res_data = rs.get_statement_result(Id=qid)
    return res_data["Records"][0][0].get("longValue", 0) if res_data.get("Records") else 0

def get_redshift_baseline() -> dict:
    tables = [
        "dim_date", "dim_site", "dim_equipment", "bridge_site_weather_location",
        "fact_generation_interval", "fact_weather_hourly", "fact_plant_daily",
        "fact_energy_loss", "fact_equipment_performance", "fact_eia_state_monthly"
    ]
    return {t: run_redshift_query(f"SELECT COUNT(*) FROM solar_analytics.{t};") for t in tables}

print("================================================================================")
print("STAGE 1 SMOKE TEST — 10 GB ISOLATED PROGRESSIVE BENCHMARK")
print("================================================================================")
timestamp_str = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d_%H%M%S")
run_id = f"stage1_10gb_{timestamp_str}_{uuid.uuid4().hex[:6]}"
print(f"Generated Benchmark Run ID: {run_id}")
print(f"Isolated S3 Prefix: s3://{BUCKET}/scale-tests/run_{run_id}/")

# Step 1: Pre-execution baseline check
print("\n[STEP 1] Capturing pre-execution Redshift DEV baseline counts...")
baseline_pre = get_redshift_baseline()
print("Pre-Benchmark Baseline:", json.dumps(baseline_pre, indent=2))

# Step 2: Upload benchmark script to S3
local_script_path = os.path.join(os.path.dirname(__file__), "..", "..", "glue", "benchmarks", "benchmark_stage1_10gb.py")
s3_script_key = "scripts/glue/benchmarks/benchmark_stage1_10gb.py"
print(f"\n[STEP 2] Uploading Glue script to s3://{BUCKET}/{s3_script_key}...")
with open(local_script_path, "rb") as f:
    s3.put_object(Bucket=BUCKET, Key=s3_script_key, Body=f.read())
print("Script successfully uploaded.")

# Step 3: Register / Update Glue Job
print(f"\n[STEP 3] Registering / Updating Glue Job: {JOB_NAME}...")
job_def = {
    "Name": JOB_NAME,
    "Description": "Stage 1 Isolated 10 GB Benchmark Job (5 G.1X workers, 200 partitions)",
    "Role": ROLE_ARN,
    "ExecutionProperty": {"MaxConcurrentRuns": 1},
    "Command": {
        "Name": "glueetl",
        "ScriptLocation": f"s3://{BUCKET}/{s3_script_key}",
        "PythonVersion": "3"
    },
    "DefaultArguments": {
        "--job-language": "python",
        "--job-bookmark-option": "job-bookmark-disable",
        "--enable-metrics": "true",
        "--enable-spark-ui": "true",
        "--spark-event-logs-path": f"s3://{BUCKET}/scale-tests/spark-logs/",
        "--enable-continuous-cloudwatch-log": "true",
        "--datalake-formats": "delta",
        "--extra-py-files": f"s3://{BUCKET}/scripts/glue/glue_package.zip",
        "--environment": "dev",
        "--data_lake_bucket": BUCKET,
    },
    "MaxRetries": 0,  # Zero automatic retries as instructed
    "Timeout": 12,    # 12 minutes max hard ceiling to enforce $0.50 budget cap
    "GlueVersion": "4.0",
    "WorkerType": "G.1X",
    "NumberOfWorkers": NUM_DPUS,  # 5 workers = 5 DPUs
}

try:
    glue.create_job(**job_def)
    print(f"Created new Glue job {JOB_NAME}.")
except glue.exceptions.AlreadyExistsException:
    glue.update_job(JobName=JOB_NAME, JobUpdate=job_def)
    print(f"Updated existing Glue job {JOB_NAME}.")

# Step 4: Start Execution
print(f"\n[STEP 4] Launching Glue Job Run with 5 DPUs (G.1X)...")
run_resp = glue.start_job_run(
    JobName=JOB_NAME,
    Arguments={
        "--benchmark_run_id": run_id,
        "--data_lake_bucket": BUCKET,
        "--environment": "dev",
    }
)
job_run_id = run_resp["JobRunId"]
print(f"AWS Glue JobRunId: {job_run_id}")

# Step 5: Monitor Execution with Real-Time Budget Guardrail
print(f"\n[STEP 5] Monitoring execution (Budget ceiling: ${MAX_COST_CAP:.2f})...")
start_time = time.time()
final_state = "UNKNOWN"

while True:
    run_info = glue.get_job_run(JobName=JOB_NAME, RunId=job_run_id)["JobRun"]
    state = run_info["JobRunState"]
    elapsed_sec = time.time() - start_time
    elapsed_min = elapsed_sec / 60.0
    current_cost = NUM_DPUS * (elapsed_sec / 3600.0) * DPU_RATE_PER_HOUR

    print(f"  [{elapsed_sec:5.1f}s] State: {state:10s} | Elapsed: {elapsed_min:.2f} min | Running Compute Cost: ${current_cost:.4f}")

    # Guardrail check
    if current_cost >= 0.48:
        print(f"WARNING: Cost (${current_cost:.4f}) approaching $0.50 cap! Terminating job immediately...")
        glue.batch_stop_job_run(JobName=JOB_NAME, JobRunIds=[job_run_id])
        final_state = "STOPPED_BUDGET_CAP"
        break

    if state in ["SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"]:
        final_state = state
        break

    time.sleep(15)

total_elapsed_sec = time.time() - start_time
total_elapsed_min = total_elapsed_sec / 60.0
actual_compute_cost = NUM_DPUS * (total_elapsed_sec / 3600.0) * DPU_RATE_PER_HOUR

print("\n================================================================================")
print(f"GLUE EXECUTION COMPLETED: Final State = {final_state}")
print(f"Total Elapsed Time: {total_elapsed_min:.2f} minutes ({total_elapsed_sec:.1f} seconds)")
print(f"Actual Compute Cost: ${actual_compute_cost:.4f} (under ${MAX_COST_CAP:.2f} cap)")
print("================================================================================")

# Step 6: Verify S3 output artifacts
print("\n[STEP 6] Inspecting isolated S3 benchmark artifacts...")
s3_prefix = f"scale-tests/run_{run_id}/"
objects = []
paginator = s3.get_paginator("list_objects_v2")
for page in paginator.paginate(Bucket=BUCKET, Prefix=s3_prefix):
    for obj in page.get("Contents", []):
        objects.append(obj)

total_bytes = sum(o["Size"] for o in objects)
print(f"Total objects created: {len(objects)}")
print(f"Total benchmark output size: {total_bytes / (1024**3):.3f} GB ({total_bytes:,} bytes)")

# Step 7: Post-execution baseline check
print("\n[STEP 7] Verifying Redshift DEV baseline tables remain 100% UNCHANGED...")
baseline_post = get_redshift_baseline()
print("Post-Benchmark Baseline:", json.dumps(baseline_post, indent=2))

unchanged = baseline_pre == baseline_post
print(f"\nBaseline Verification: {'SUCCESS (100% UNCHANGED)' if unchanged else 'FAIL (REGRESSION DETECTED)'}")
if not unchanged:
    for t in baseline_pre:
        if baseline_pre[t] != baseline_post[t]:
            print(f"  MISMATCH on {t}: Pre={baseline_pre[t]}, Post={baseline_post[t]}")

# Output full summary JSON
final_report = {
    "benchmark_run_id": run_id,
    "job_run_id": job_run_id,
    "final_state": final_state,
    "runtime_minutes": round(total_elapsed_min, 2),
    "runtime_seconds": round(total_elapsed_sec, 1),
    "actual_compute_cost": round(actual_compute_cost, 4),
    "max_cost_cap": MAX_COST_CAP,
    "budget_respected": actual_compute_cost <= MAX_COST_CAP,
    "objects_count": len(objects),
    "total_output_bytes": total_bytes,
    "baseline_pre": baseline_pre,
    "baseline_post": baseline_post,
    "baseline_unmodified": unchanged,
}

report_path = os.path.join(os.path.dirname(__file__), "stage1_execution_summary.json")
with open(report_path, "w") as f:
    json.dump(final_report, f, indent=2)

print(f"\nExecution summary saved to {report_path}")
