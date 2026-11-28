import boto3
import json
from datetime import datetime

sfn = boto3.client('stepfunctions', region_name='us-east-1')
arn = 'arn:aws:states:us-east-1:458563125213:execution:solar-fleet-pipeline-dev:remediation-20261029-153336'
desc = sfn.describe_execution(executionArn=arn)
print("=== STEP FUNCTIONS EXECUTION ===")
print("ARN:", desc['executionArn'])
print("Name:", desc['name'])
print("Status:", desc['status'])
print("StartDate:", desc['startDate'])
print("StopDate:", desc['stopDate'])
duration = (desc['stopDate'] - desc['startDate']).total_seconds()
print(f"Duration: {duration:.1f}s ({duration/60:.2f} mins)")

events = []
paginator = sfn.get_paginator('get_execution_history')
for page in paginator.paginate(executionArn=arn):
    events.extend(page['events'])

state_entries = {}
state_exits = {}
failures = []

for e in events:
    t = e['type']
    if 'StateEntered' in t:
        name = e['stateEnteredEventDetails']['name']
        state_entries[name] = e['timestamp']
    elif 'StateExited' in t:
        name = e['stateExitedEventDetails']['name']
        state_exits[name] = e['timestamp']
    elif any(k in t for k in ['Failed', 'Aborted', 'TimedOut']):
        failures.append(e)

print(f"\nTotal History Events: {len(events)}")
print(f"Total Failures/Aborts/Timeouts: {len(failures)}")
if failures:
    for f in failures:
        print(" Failure:", f['type'], f.get('executionFailedEventDetails', {}))

print("\nState Lifecycle Summary:")
for name in state_entries:
    exit_ts = state_exits.get(name)
    st = "SUCCEEDED" if exit_ts else "UNFINISHED"
    dur = (exit_ts - state_entries[name]).total_seconds() if exit_ts else -1
    print(f"  - {name}: Status={st}, Duration={dur:.1f}s, Entered={state_entries[name].isoformat()}, Exited={exit_ts.isoformat() if exit_ts else 'N/A'}")
