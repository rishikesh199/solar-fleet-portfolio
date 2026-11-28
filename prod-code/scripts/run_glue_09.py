import boto3
import time
import sys

sys.stdout.reconfigure(line_buffering=True)

glue = boto3.client('glue', region_name='us-east-1')
logs = boto3.client('logs', region_name='us-east-1')
JOB_NAME = "solar-fleet-09_gold_generation-dev"

print(f"Starting targeted execution of Glue Job: {JOB_NAME}...")
resp = glue.start_job_run(
    JobName=JOB_NAME,
    Arguments={
        '--environment': 'dev',
        '--run_date': 'latest',
        '--data_lake_bucket': 'solar-fleet-data-dev-dce2bda6',
        '--source': '09_gold_generation'
    }
)
run_id = resp.get('JobRunId', resp.get('Id', resp.get('RunId')))
print(f"Glue Job Run ID: {run_id}")

start_time = time.time()
while True:
    status_resp = glue.get_job_run(JobName=JOB_NAME, RunId=run_id)['JobRun']
    state = status_resp['JobRunState']
    elapsed = time.time() - start_time
    print(f"Job Status: {state} ({elapsed:.1f}s elapsed)")
    if state in ("SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"):
        break
    time.sleep(15)

print(f"\nFinal State: {state}")
if state != "SUCCEEDED":
    err = status_resp.get('ErrorMessage', 'Unknown error')
    print(f"Error Message: {err}")

# Print CloudWatch logs
print("\nFetching CloudWatch logs...")
try:
    events = logs.get_log_events(
        logGroupName='/aws-glue/jobs/output',
        logStreamName=run_id,
        limit=100
    )
    for e in events['events']:
        print(" ", e['message'].strip())
except Exception as ex:
    print(f"Output stream: {ex}")
    try:
        events = logs.get_log_events(
            logGroupName='/aws-glue/jobs/error',
            logStreamName=run_id,
            limit=100
        )
        for e in events['events']:
            print(" ", e['message'].strip())
    except Exception as ex2:
        print(f"Error stream: {ex2}")
