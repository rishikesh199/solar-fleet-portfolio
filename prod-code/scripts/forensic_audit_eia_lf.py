import boto3
import json

sfn = boto3.client('stepfunctions', region_name='us-east-1')
glue = boto3.client('glue', region_name='us-east-1')
lf = boto3.client('lakeformation', region_name='us-east-1')
iam = boto3.client('iam', region_name='us-east-1')

print("=== EIA Glue JobRuns ===")
try:
    eia_runs = glue.get_job_runs(JobName='solar-fleet-04_bronze_eia-dev', MaxResults=5)['JobRuns']
    for r in eia_runs:
        print(f"Id: {r['Id']}, State: {r['JobRunState']}, Started: {r['StartedOn']}, Completed: {r.get('CompletedOn')}, Args: {r.get('Arguments')}, Error: {r.get('ErrorMessage')}")
except Exception as e:
    print("Error getting 04_bronze_eia runs:", e)

print("\n=== Step Functions State Machine Executions ===")
try:
    sm_list = sfn.list_state_machines()['stateMachines']
    for sm in sm_list:
        print("State Machine:", sm['name'], sm['stateMachineArn'])
        execs = sfn.list_executions(stateMachineArn=sm['stateMachineArn'], maxResults=5)['executions']
        for ex in execs:
            print(f"  Execution: {ex['name']}, Status: {ex['status']}, Started: {ex['startDate']}, Stop: {ex.get('stopDate')}")
except Exception as e:
    print("Error getting SFN executions:", e)

print("\n=== Lake Formation Settings ===")
try:
    settings = lf.get_data_lake_settings()['DataLakeSettings']
    print("DataLakeAdmins:", [a['DataLakePrincipalIdentifier'] for a in settings.get('DataLakeAdmins', [])])
    print("CreateDatabaseDefaultPermissions:", settings.get('CreateDatabaseDefaultPermissions'))
    print("CreateTableDefaultPermissions:", settings.get('CreateTableDefaultPermissions'))
except Exception as e:
    print("Error LF settings:", e)

print("\n=== Lake Formation Resources ===")
try:
    resources = lf.list_resources()['ResourceInfoList']
    for res in resources:
        print(f"ResourceArn: {res['ResourceArn']}, RoleArn: {res['RoleArn']}, VerificationStatus: {res.get('VerificationStatus')}")
except Exception as e:
    print("Error LF resources:", e)

print("\n=== Lake Formation Permissions for Glue & Redshift ===")
try:
    perms = lf.list_permissions()['PrincipalResourcePermissions']
    for p in perms:
        principal = p['Principal']['DataLakePrincipalIdentifier']
        if any(k in principal for k in ['glue-execution', 'redshift', 'lakeformation-admin']):
            print(f"Principal: {principal.split('/')[-1]}, Resource: {p['Resource']}, Perms: {p['Permissions']}")
except Exception as e:
    print("Error LF permissions:", e)
