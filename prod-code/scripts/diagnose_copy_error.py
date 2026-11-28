"""Diagnose exact COPY error in Redshift."""
import time
import boto3

WORKGROUP = "default-workgroup"
DATABASE = "solar_fleet_prod"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
client = boto3.client("redshift-data", region_name="us-east-1")

def run(sql):
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        desc = client.describe_statement(Id=stmt_id)
        status = desc["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
    print(f"Status: {status}")
    if status == "FAILED":
        print(f"Error: {desc.get('Error')}")
    elif status == "FINISHED" and desc.get("HasResultSet"):
        res = client.get_statement_result(Id=stmt_id)
        for r in res.get("Records", []):
            print([list(c.values())[0] for c in r])

print("--- Checking stl_load_errors ---")
run("SELECT starttime, filename, colname, type, err_reason FROM stl_load_errors ORDER BY starttime DESC LIMIT 5;")

print("--- Checking sys_load_error_detail ---")
run("SELECT start_time, file_name, column_name, column_type, error_message FROM sys_load_error_detail ORDER BY start_time DESC LIMIT 5;")
