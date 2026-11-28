"""Complete Zero-Workload and Infrastructure State Audit.
Independently inspects all 13 PROD Glue jobs, Step Functions state machine,
3 EventBridge rules, PROD S3 bucket, and PROD DynamoDB tables.
"""
import json
import boto3

session = boto3.Session(region_name="us-east-1")
glue = session.client("glue")
sfn = session.client("stepfunctions")
events = session.client("events")
s3 = session.client("s3")
ddb = session.client("dynamodb")
sts = session.client("sts")

account_id = sts.get_caller_identity()["Account"]

print("=" * 80)
print("ZERO-WORKLOAD AND INFRASTRUCTURE STATE AUDIT")
print("=" * 80)

audit_report = {
    "glue_jobs": {},
    "step_functions": {},
    "eventbridge_rules": {},
    "s3_bucket": {},
    "dynamodb_tables": {}
}

# 1. Glue Jobs
glue_jobs = sorted([j["Name"] for j in glue.get_jobs()["Jobs"] if j["Name"].endswith("-prod")])
print(f"\n1. Discovered PROD Glue Jobs ({len(glue_jobs)}):")
for jname in glue_jobs:
    runs = []
    paginator = glue.get_paginator("get_job_runs")
    for page in paginator.paginate(JobName=jname):
        runs.extend(page.get("JobRuns", []))
    audit_report["glue_jobs"][jname] = {
        "run_count": len(runs),
        "runs": runs
    }
    print(f"  {jname:<42} -> Run Count: {len(runs)}")

# 2. Step Functions
sfn_arn = f"arn:aws:states:us-east-1:{account_id}:stateMachine:solar-fleet-pipeline-prod"
sfn_desc = sfn.describe_state_machine(stateMachineArn=sfn_arn)
sfn_execs = []
paginator = sfn.get_paginator("list_executions")
for page in paginator.paginate(stateMachineArn=sfn_arn):
    sfn_execs.extend(page.get("executions", []))
audit_report["step_functions"] = {
    "arn": sfn_arn,
    "name": sfn_desc["name"],
    "status": sfn_desc["status"],
    "created_date": str(sfn_desc["creationDate"]),
    "execution_count": len(sfn_execs),
    "executions": sfn_execs
}
print(f"\n2. Step Functions Pipeline: {sfn_desc['name']}")
print(f"  ARN: {sfn_arn}")
print(f"  Status: {sfn_desc['status']}, Executions Count: {len(sfn_execs)}")

# 3. EventBridge Rules
rule_names = [
    "solar-fleet-daily-pipeline-prod",
    "solar-fleet-hourly-health-prod",
    "solar-fleet-weekly-maintenance-prod"
]
print(f"\n3. EventBridge Ingestion & Maintenance Rules ({len(rule_names)}):")
for rname in rule_names:
    rdesc = events.describe_rule(Name=rname)
    targets = events.list_targets_by_rule(Rule=rname)["Targets"]
    audit_report["eventbridge_rules"][rname] = {
        "arn": rdesc["Arn"],
        "state": rdesc["State"],
        "schedule_expression": rdesc.get("ScheduleExpression"),
        "targets": targets
    }
    target_arns = [t["Arn"] for t in targets]
    print(f"  {rname:<38} -> State: {rdesc['State']:<8} | Expr: {rdesc.get('ScheduleExpression'):<20} | Targets: {target_arns}")

# 4. S3 Bucket
prod_bucket = "solar-fleet-data-prod-213d3bb7"
pab = s3.get_public_access_block(Bucket=prod_bucket)["PublicAccessBlockConfiguration"]
enc = s3.get_bucket_encryption(Bucket=prod_bucket)["ServerSideEncryptionConfiguration"]
ver = s3.get_bucket_versioning(Bucket=prod_bucket).get("Status", "Disabled")

objs = []
paginator = s3.get_paginator("list_objects_v2")
for page in paginator.paginate(Bucket=prod_bucket):
    objs.extend(page.get("Contents", []))

total_bytes = sum(o["Size"] for o in objs)
expected_prefixes = ["bronze/", "gold/", "lineage/", "quarantine/", "raw/", "silver/", "temp/"]
actual_keys = sorted([o["Key"] for o in objs])

audit_report["s3_bucket"] = {
    "bucket_name": prod_bucket,
    "pab": pab,
    "encryption": enc,
    "versioning": ver,
    "object_count": len(objs),
    "total_storage_bytes": total_bytes,
    "keys": actual_keys,
    "expected_prefixes_match": actual_keys == expected_prefixes
}
print(f"\n4. S3 PROD Bucket: {prod_bucket}")
print(f"  Object Count: {len(objs)}, Total Storage: {total_bytes} bytes")
print(f"  Keys found: {actual_keys}")
print(f"  All 7 Expected Prefixes Present & 0 bytes data: {actual_keys == expected_prefixes and total_bytes == 0}")

# 5. DynamoDB Tables
ddb_tables = [
    "solar-fleet-ingestion-control-prod",
    "solar-fleet-audit-log-prod"
]
print(f"\n5. DynamoDB PROD Tables ({len(ddb_tables)}):")
for tname in ddb_tables:
    tdesc = ddb.describe_table(TableName=tname)["Table"]
    billing = tdesc.get("BillingModeSummary", {}).get("BillingMode", "PAY_PER_REQUEST")
    item_count = tdesc.get("ItemCount", 0)
    audit_report["dynamodb_tables"][tname] = {
        "status": tdesc["TableStatus"],
        "billing_mode": billing,
        "item_count": item_count,
        "size_bytes": tdesc.get("TableSizeBytes", 0)
    }
    print(f"  {tname:<38} -> Status: {tdesc['TableStatus']:<8} | Billing: {billing} | Item Count: {item_count}")

with open("scripts/zero_workload_audit_dump.json", "w") as f:
    json.dump(audit_report, f, indent=2, default=str)

print("\nSaved Zero-Workload audit dump to scripts/zero_workload_audit_dump.json")
