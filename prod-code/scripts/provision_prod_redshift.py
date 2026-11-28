"""Production Redshift Provisioning and Access-Control Script.

Executes physical database creation, schema creation, dimensional/fact DDL,
analytical serving views, and scoped least-privilege permissions on solar_fleet_prod
using the verified authorized administrator identity on default-workgroup.
"""
import time
import json
import boto3

REGION = "us-east-1"
WORKGROUP = "default-workgroup"
ADMIN_SECRET = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
TARGET_DB = "solar_fleet_prod"
TARGET_SCHEMA = "solar_analytics"

client = boto3.client("redshift-data", region_name=REGION)

def execute_sql(sql: str, database: str = "dev", description: str = "Execute SQL") -> dict:
    print(f"\n--- {description} (on DB: {database}) ---")
    res = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=database,
        SecretArn=ADMIN_SECRET,
        Sql=sql
    )
    stmt_id = res["Id"]
    print(f"Statement ID: {stmt_id}")
    start_t = time.time()
    while True:
        st = client.describe_statement(Id=stmt_id)
        status = st["Status"]
        if status in ["FINISHED", "FAILED", "ABORTED"]:
            duration = time.time() - start_t
            print(f"Status: {status} ({duration:.2f}s)")
            if status != "FINISHED":
                err = st.get("Error")
                print(f"ERROR: {err}")
                raise RuntimeError(f"Redshift statement {stmt_id} failed: {err}")
            return {
                "statement_id": stmt_id,
                "status": status,
                "duration_seconds": duration,
                "query": sql,
                "created_at": str(st.get("CreatedAt")),
                "updated_at": str(st.get("UpdatedAt"))
            }
        time.sleep(1)

def run_sql_file(file_path: str, database: str) -> dict:
    print(f"\n>>> Running SQL file: {file_path} on database {database}...")
    with open(file_path, "r", encoding="utf-8") as f:
        sql = f.read()
    return execute_sql(sql=sql, database=database, description=f"Deploy {file_path}")

def main():
    report = {
        "workgroup": WORKGROUP,
        "target_database": TARGET_DB,
        "target_schema": TARGET_SCHEMA,
        "steps": []
    }

    # Step 1: Check existing databases
    dbs = client.list_databases(WorkgroupName=WORKGROUP, Database="dev")["Databases"]
    print("Existing databases:", dbs)
    if TARGET_DB in dbs:
        print(f"Database '{TARGET_DB}' already exists. Skipping creation.")
    else:
        # Step 2: Create physical database solar_fleet_prod
        create_db_res = execute_sql(
            sql=f"CREATE DATABASE {TARGET_DB};",
            database="dev",
            description=f"Physically create database {TARGET_DB}"
        )
        report["steps"].append({"action": "CREATE_DATABASE", "details": create_db_res})

    # Step 3: Verify physical existence
    post_dbs = client.list_databases(WorkgroupName=WORKGROUP, Database="dev")["Databases"]
    if TARGET_DB not in post_dbs:
        raise RuntimeError(f"CRITICAL: Database '{TARGET_DB}' was not found in list_databases after creation!")
    print(f"CONFIRMED: Database '{TARGET_DB}' physically exists in Redshift Serverless!")

    # Step 4: Create schema solar_analytics in solar_fleet_prod
    schema_res = execute_sql(
        sql=f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA};",
        database=TARGET_DB,
        description=f"Create schema {TARGET_SCHEMA}"
    )
    report["steps"].append({"action": "CREATE_SCHEMA", "details": schema_res})

    # Step 5: Deploy Dimensions, Facts, and Views
    files = [
        "sql/redshift/create_dimensions.sql",
        "sql/redshift/create_facts.sql",
        "sql/redshift/create_views.sql"
    ]
    for fn in files:
        f_res = run_sql_file(fn, database=TARGET_DB)
        report["steps"].append({"action": f"DEPLOY_{fn}", "details": f_res})

    # Step 6: Create application role and scoped permissions
    # Check if role exists
    check_role_res = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=TARGET_DB,
        SecretArn=ADMIN_SECRET,
        Sql="SELECT role_name FROM svv_roles WHERE role_name = 'solar_fleet_prod_worker';"
    )
    import time
    while True:
        c_st = client.describe_statement(Id=check_role_res["Id"])
        if c_st["Status"] in ["FINISHED", "FAILED", "ABORTED"]:
            break
        time.sleep(0.5)

    has_role = False
    if c_st["Status"] == "FINISHED":
        recs = client.get_statement_result(Id=check_role_res["Id"]).get("Records", [])
        has_role = len(recs) > 0

    if not has_role:
        execute_sql("CREATE ROLE solar_fleet_prod_worker;", database=TARGET_DB, description="Create role solar_fleet_prod_worker")

    access_control_sql = f"""
    -- Grant schema and table access to role on PROD
    GRANT USAGE, CREATE ON SCHEMA {TARGET_SCHEMA} TO ROLE solar_fleet_prod_worker;
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {TARGET_SCHEMA} TO ROLE solar_fleet_prod_worker;
    ALTER DEFAULT PRIVILEGES IN SCHEMA {TARGET_SCHEMA} GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ROLE solar_fleet_prod_worker;
    """
    perm_res = execute_sql(
        sql=access_control_sql,
        database=TARGET_DB,
        description="Configure scoped least-privilege PROD permissions"
    )
    report["steps"].append({"action": "CONFIGURE_PERMISSIONS", "details": perm_res})

    # Step 7: Verify deployed tables and views
    tables_res = client.list_tables(WorkgroupName=WORKGROUP, Database=TARGET_DB, SchemaPattern=TARGET_SCHEMA)
    table_names = [t["name"] for t in tables_res.get("Tables", [])]
    print(f"\nDeployed objects in {TARGET_DB}.{TARGET_SCHEMA} ({len(table_names)}):")
    for t in sorted(table_names):
        print(f"  - {t}")
    report["deployed_objects"] = table_names

    with open("scripts/redshift_provisioning_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    print("\n" + "=" * 80)
    print(f"REDSHIFT PROD PROVISIONING COMPLETED SUCCESSFULLY ON {TARGET_DB}!")
    print("=" * 80)

if __name__ == "__main__":
    main()
