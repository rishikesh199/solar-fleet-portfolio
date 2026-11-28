"""Monitor running Step Functions execution."""
import boto3
import time

sf = boto3.client("stepfunctions", region_name="us-east-1")
exec_arn = "arn:aws:states:us-east-1:458563125213:execution:solar-fleet-pipeline-dev:remediation-20261029-153336"

seen_events = set()
start_time = time.time()

print(f"Monitoring execution: {exec_arn}")

while True:
    desc = sf.describe_execution(executionArn=exec_arn)
    status = desc.get("status")
    elapsed = time.time() - start_time
    
    try:
        hist = sf.get_execution_history(executionArn=exec_arn, reverseOrder=False, maxResults=100)
        for ev in hist.get("events", []):
            ev_id = ev["id"]
            if ev_id not in seen_events:
                seen_events.add(ev_id)
                ev_type = ev["type"]
                details = ""
                for k in ["stateEnteredEventDetails", "stateExitedEventDetails", "taskSucceededEventDetails", "taskFailedEventDetails", "executionFailedEventDetails"]:
                    if k in ev:
                        details = str(ev[k])
                        break
                print(f"[{elapsed:6.1f}s] {ev_type:<28} | {details[:100]}", flush=True)
    except Exception as err:
        print(f"History poll error: {err}", flush=True)
        
    if status in ("SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"):
        print(f"\nExecution finished with status: {status} in {elapsed:.1f}s", flush=True)
        if status != "SUCCEEDED":
            print(f"Failure cause: {desc.get('cause')}", flush=True)
            print(f"Failure error: {desc.get('error')}", flush=True)
        break
        
    time.sleep(12)
