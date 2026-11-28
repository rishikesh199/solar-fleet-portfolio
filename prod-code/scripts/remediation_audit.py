"""Remediation audit script for Workstreams A, C, D, E.
Executes read-only AWS service API calls to gather exact evidence.
Never exposes secret values.
"""
import json
import boto3

session = boto3.Session(region_name="us-east-1")

print("=" * 80)
print("WORKSTREAM A: REDSHIFT STATEMENT FORENSICS")
print("=" * 80)
redshift_data = session.client("redshift-data")
stmt_id = "0050a8be-eef3-4aa9-a286-3fe83404bac1"

try:
    desc = redshift_data.describe_statement(Id=stmt_id)
    print(f"Statement ID: {stmt_id}")
    print(f"Status: {desc.get('Status')}")
    print(f"QueryString: {desc.get('QueryString')}")
    print(f"CreatedAt: {desc.get('CreatedAt')}")
    print(f"UpdatedAt: {desc.get('UpdatedAt')}")
    print(f"Duration: {desc.get('Duration')}")
    print(f"Error: {desc.get('Error')}")
    print(f"WorkgroupName: {desc.get('WorkgroupName')}")
    print(f"Database: {desc.get('Database')}")
except Exception as e:
    print(f"Error describing statement {stmt_id}: {e}")

# Check databases list
try:
    dbs = redshift_data.list_databases(WorkgroupName="default-workgroup", Database="dev")
    print(f"Databases in default-workgroup: {dbs.get('Databases')}")
    print(f"Does solar_fleet_prod exist? {'solar_fleet_prod' in dbs.get('Databases', [])}")
    print(f"Does solar_fleet_real_5y exist? {'solar_fleet_real_5y' in dbs.get('Databases', [])}")
except Exception as e:
    print(f"Error listing databases: {e}")

# Check tables in solar_fleet_real_5y
try:
    schemas = redshift_data.list_schemas(WorkgroupName="default-workgroup", Database="solar_fleet_real_5y")
    print(f"Schemas in solar_fleet_real_5y: {schemas.get('Schemas')}")
    tables = redshift_data.list_tables(WorkgroupName="default-workgroup", Database="solar_fleet_real_5y", SchemaPattern="solar_analytics")
    print(f"Tables in solar_analytics schema: {[t.get('name') for t in tables.get('Tables', [])]}")
except Exception as e:
    print(f"Error listing tables in solar_fleet_real_5y: {e}")

print("\n" + "=" * 80)
print("WORKSTREAM D: ZERO PRODUCTION WORKLOAD AUDIT")
print("=" * 80)
glue = session.client("glue")
sfn = session.client("stepfunctions")
events = session.client("events")
lambda_client = session.client("lambda")
cw = session.client("cloudwatch")

# Glue Jobs Audit
jobs_resp = glue.get_jobs()
prod_jobs = sorted([j["Name"] for j in jobs_resp.get("Jobs", []) if j["Name"].endswith("-prod")])
print(f"Found {len(prod_jobs)} PROD Glue Jobs:")
job_audit_results = []
for j in prod_jobs:
    runs = glue.get_job_runs(JobName=j).get("JobRuns", [])
    job_audit_results.append((j, len(runs)))
    print(f"  {j}: Run Count = {len(runs)}")

# Step Functions Audit
sts = session.client("sts")
account_id = sts.get_caller_identity()["Account"]
sfn_arn = f"arn:aws:states:us-east-1:{account_id}:stateMachine:solar-fleet-pipeline-prod"
sfn_executions = sfn.list_executions(stateMachineArn=sfn_arn).get("executions", [])
print(f"Step Functions ({sfn_arn}) Executions Count: {len(sfn_executions)}")

# EventBridge Rules Audit
rules = [
    "solar-fleet-daily-pipeline-prod",
    "solar-fleet-hourly-health-prod",
    "solar-fleet-weekly-maintenance-prod"
]
for r in rules:
    rule_desc = events.describe_rule(Name=r)
    targets = events.list_targets_by_rule(Rule=r).get("Targets", [])
    print(f"EventBridge Rule: {r}")
    print(f"  State: {rule_desc.get('State')}")
    print(f"  Schedule: {rule_desc.get('ScheduleExpression')}")
    print(f"  Targets Count: {len(targets)}")
    for tgt in targets:
        print(f"    Target ID: {tgt.get('Id')}, Arn: {tgt.get('Arn')}")

# Lambda Functions Audit
lambdas = [
    "solar-fleet-nsrdb-ingestion-prod",
    "solar-fleet-nasa-power-ingestion-prod",
    "solar-fleet-eia-ingestion-prod",
    "solar-fleet-pvdaq-ingestion-prod"
]
logs_client = session.client("logs")
for fn in lambdas:
    fn_desc = lambda_client.get_function(FunctionName=fn)["Configuration"]
    log_group_name = f"/aws/lambda/{fn}"
    # Check log streams
    try:
        streams = logs_client.describe_log_streams(logGroupName=log_group_name).get("logStreams", [])
        stream_count = len(streams)
    except Exception as e:
        stream_count = f"Error/None: {e}"
    print(f"Lambda Function: {fn}")
    print(f"  Runtime: {fn_desc.get('Runtime')}, LastModified: {fn_desc.get('LastModified')}")
    print(f"  Log Group ({log_group_name}) Streams Count: {stream_count}")

# Redshift Statement History Audit
statements = redshift_data.list_statements(WorkgroupName="default-workgroup", MaxResults=20).get("Statements", [])
print(f"\nRecent Redshift Data API Statements on default-workgroup ({len(statements)} total returned):")
for s in statements:
    print(f"  ID: {s.get('Id')} | Status: {s.get('Status')} | Query: {s.get('QueryString')} | Created: {s.get('CreatedAt')}")
