"""Deploy Redshift schemas, tables, and views to separate database solar_fleet_real_5y."""
import boto3
import time

DATABASE = "solar_fleet_real_5y"
WORKGROUP = "default-workgroup"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"

client = boto3.client("redshift-data")

def run_sql_file(file_path):
    print(f"\n>>> Running SQL file: {file_path} on database {DATABASE}...")
    with open(file_path, "r", encoding="utf-8") as f:
        sql = f.read()
    
    # execute
    res = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = res["Id"]
    print(f"Statement ID: {stmt_id}")
    
    while True:
        status_res = client.describe_statement(Id=stmt_id)
        status = status_res["Status"]
        if status in ["FINISHED", "FAILED", "ABORTED"]:
            print(f"Status: {status}")
            if status != "FINISHED":
                print("Error:", status_res.get("Error"))
                raise RuntimeError(f"SQL execution failed: {status_res.get('Error')}")
            break
        time.sleep(1)

def main():
    print("Starting DDL deployment to solar_fleet_real_5y...")
    files = [
        "sql/redshift/create_dimensions.sql",
        "sql/redshift/create_facts.sql",
        "sql/redshift/create_views.sql"
    ]
    for fn in files:
        run_sql_file(fn)
    print("\nSUCCESS: All dimensions, facts, and views deployed to solar_fleet_real_5y!")

if __name__ == "__main__":
    main()
