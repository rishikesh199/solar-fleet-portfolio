"""
Monitor 100 GB Glue Job Run
Job: solar-fleet-benchmark-stage2-100gb-dev
RunId: jr_049f1a9d7374b0345378f7f16b04202a09ffa7f2a2d4529bd2ca7ca4c1d29cbb
"""
import time
import sys
import boto3

job_name = "solar-fleet-benchmark-stage2-100gb-dev"
run_id = "jr_049f1a9d7374b0345378f7f16b04202a09ffa7f2a2d4529bd2ca7ca4c1d29cbb"

client = boto3.client("glue", region_name="us-east-1")
start_t = time.time()
print(f"Monitoring 100 GB Glue Job: {job_name} ({run_id})", flush=True)

while True:
    resp = client.get_job_run(JobName=job_name, RunId=run_id)
    run = resp["JobRun"]
    state = run.get("JobRunState")
    elapsed = int(time.time() - start_t)
    exec_time = run.get("ExecutionTime", 0)
    dpu_seconds = run.get("DPUSeconds", 0.0)

    print(f"[{elapsed}s elapsed] Status: {state} | ExecTime: {exec_time}s | DPU-Seconds: {dpu_seconds}", flush=True)

    if state in ["SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT", "ERROR"]:
        print(f"\nFinal State: {state}", flush=True)
        print(f"Total Execution Time: {exec_time}s ({exec_time/60.0:.2f} min)", flush=True)
        print(f"DPU-Seconds: {dpu_seconds}", flush=True)
        if "ErrorMessage" in run:
            print(f"Error Message: {run['ErrorMessage']}", flush=True)
        sys.exit(0 if state == "SUCCEEDED" else 1)

    time.sleep(25)
