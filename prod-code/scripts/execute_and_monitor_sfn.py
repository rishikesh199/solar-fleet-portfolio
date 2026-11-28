"""Start and monitor single controlled Step Functions execution for Priority Remediation."""
import boto3
import json
import time
from datetime import datetime

sf = boto3.client("stepfunctions", region_name="us-east-1")
sm_arn = "arn:aws:states:us-east-1:458563125213:stateMachine:solar-fleet-pipeline-dev"

timestamp_str = datetime.now().strftime("%Y%m%d-%H%M%S")
exec_name = f"remediation-{timestamp_str}"
payload = {
    "run_date": "2026-10-29",
    "environment": "dev",
    "test": False
}

print(f"Starting execution: {exec_name}")
resp = sf.start_execution(
    stateMachineArn=sm_arn,
    name=exec_name,
    input=json.dumps(payload)
)
exec_arn = resp["executionArn"]
print(f"Execution ARN: {exec_arn}")
print(f"Started at: {resp.get('startDate')}")

seen_events = set()
start_time = time.time()

while True:
    desc = sf.describe_execution(executionArn=exec_arn)
    status = desc.get("status")
    elapsed = time.time() - start_time
    
    # Poll execution history for new events
    try:
        hist = sf.get_execution_history(executionArn=exec_arn, reverseOrder=True, maxResults=20)
        for ev in reversed(hist.get("events", [])):
            ev_id = ev["id"]
            if ev_id not in seen_events:
                seen_events.add(ev_id)
                ev_type = ev["type"]
                details = ""
                for k in ["stateEnteredEventDetails", "stateExitedEventDetails", "taskSucceededEventDetails", "taskFailedEventDetails", "executionFailedEventDetails"]:
                    if k in ev:
                        details = str(ev[k])
                        break
                print(f"[{elapsed:.1f}s] {ev_type} | {details[:120]}")
    except Exception as err:
        pass
        
    if status in ("SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"):
        print(f"\nExecution finished with status: {status} in {elapsed:.1f}s")
        if status != "SUCCEEDED":
            print(f"Failure cause: {desc.get('cause')}")
            print(f"Failure error: {desc.get('error')}")
        break
        
    time.sleep(15)
