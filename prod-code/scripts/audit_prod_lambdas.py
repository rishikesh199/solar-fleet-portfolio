"""Deep audit of all four PROD Lambda functions:
Metadata, triggers, event source mappings, policies, CloudWatch Invocations metrics,
CloudTrail configuration and events, CloudWatch log streams.
"""
import json
from datetime import datetime, timedelta, timezone
import boto3

session = boto3.Session(region_name="us-east-1")
lam = session.client("lambda")
cw = session.client("cloudwatch")
logs = session.client("logs")
ct = session.client("cloudtrail")

funcs = [
    "solar-fleet-nsrdb-ingestion-prod",
    "solar-fleet-nasa-power-ingestion-prod",
    "solar-fleet-eia-ingestion-prod",
    "solar-fleet-pvdaq-ingestion-prod"
]

print("=" * 80)
print("AUDITING PROD LAMBDA FUNCTIONS")
print("=" * 80)

audit_results = {}

# Time window: past 24 hours to cover before and after deployment
now_utc = datetime.now(timezone.utc)
start_utc = now_utc - timedelta(hours=24)

for fn in funcs:
    print(f"\n--- Function: {fn} ---")
    fn_audit = {}
    
    # 1. Configuration & Metadata
    try:
        conf = lam.get_function(FunctionName=fn)["Configuration"]
        fn_audit["arn"] = conf["FunctionArn"]
        fn_audit["runtime"] = conf["Runtime"]
        fn_audit["last_modified"] = conf["LastModified"]
        fn_audit["code_size"] = conf["CodeSize"]
        fn_audit["state"] = conf.get("State", "Active")
        print(f"  ARN: {conf['FunctionArn']}")
        print(f"  Last Modified: {conf['LastModified']}")
    except Exception as e:
        fn_audit["error"] = str(e)
        print(f"  Error getting configuration: {e}")
        continue

    # 2. Invocations policy / triggers
    try:
        policy_resp = lam.get_policy(FunctionName=fn)
        fn_audit["policy"] = json.loads(policy_resp["Policy"])
        print(f"  Resource Policy Statements: {len(fn_audit['policy'].get('Statement', []))}")
    except lam.exceptions.ResourceNotFoundException:
        fn_audit["policy"] = None
        print("  Resource Policy: None (No public or cross-service push triggers configured)")
    except Exception as e:
        fn_audit["policy"] = str(e)

    # 3. Event Source Mappings
    esm = lam.list_event_source_mappings(FunctionName=fn)["EventSourceMappings"]
    fn_audit["event_source_mappings"] = esm
    print(f"  Event Source Mappings count: {len(esm)}")

    # 4. CloudWatch Logs
    log_group_name = f"/aws/lambda/{fn}"
    try:
        streams = logs.describe_log_streams(logGroupName=log_group_name)["logStreams"]
        fn_audit["log_streams_count"] = len(streams)
        print(f"  CloudWatch Log Streams: {len(streams)}")
    except Exception as e:
        fn_audit["log_streams_count"] = 0
        fn_audit["log_error"] = str(e)
        print(f"  Log streams query: {e}")

    # 5. CloudWatch Invocations Metric
    metric_resp = cw.get_metric_data(
        MetricDataQueries=[
            {
                "Id": "invocations",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/Lambda",
                        "MetricName": "Invocations",
                        "Dimensions": [
                            {"Name": "FunctionName", "Value": fn}
                        ]
                    },
                    "Period": 300,
                    "Stat": "Sum"
                },
                "ReturnData": True
            }
        ],
        StartTime=start_utc,
        EndTime=now_utc
    )
    datapoints = metric_resp["MetricDataResults"][0]["Values"]
    sum_invocations = sum(datapoints)
    fn_audit["metric_datapoints_count"] = len(datapoints)
    fn_audit["metric_sum_invocations"] = sum_invocations
    print(f"  CW Invocations Metric Datapoints (past 24h): {len(datapoints)}, Total Sum: {sum_invocations}")

    audit_results[fn] = fn_audit

# CloudTrail Trails Check
print("\n--- CloudTrail Inspection ---")
trails = ct.describe_trails()["trailList"]
print(f"Configured Trails count: {len(trails)}")
for t in trails:
    print(f"  Trail Name: {t['Name']}, S3Bucket: {t.get('S3BucketName')}, MultiRegion: {t.get('IsMultiRegionTrail')}")
    # Check event selectors for Lambda data events
    try:
        selectors = ct.get_event_selectors(TrailName=t['TrailARN'])
        print(f"    Event Selectors: {selectors.get('EventSelectors', [])}")
        print(f"    Advanced Selectors: {selectors.get('AdvancedEventSelectors', [])}")
    except Exception as e:
        print(f"    Error getting selectors: {e}")

with open("scripts/lambda_audit_dump.json", "w") as f:
    json.dump(audit_results, f, indent=2, default=str)

print("\nSaved Lambda audit dump to scripts/lambda_audit_dump.json")
