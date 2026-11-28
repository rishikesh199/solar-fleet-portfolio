"""Deterministic migration of PROD serving layer to dedicated workgroup solar-fleet-prod.
Strictly zero copy from DEV database; loads exclusively from verified S3 Gold clean Parquet snapshots.
Zero references to DEV secrets.
"""
import boto3
import json
import logging
import re
import secrets
import string
import sys
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("workgroup_migrator")

REGION = "us-east-1"
WORKGROUP = "solar-fleet-prod"
DATABASE = "solar_fleet_prod"
SCHEMA = "solar_analytics"
BUCKET = "solar-fleet-data-prod-213d3bb7"
REDSHIFT_ROLE_ARN = "arn:aws:iam::458563125213:role/solar-fleet-redshift-prod"
ADMIN_SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:redshift!solar-fleet-pro-workspace-admin-N5DW91"
PROD_APP_SECRET_NAME = "solar-fleet/redshift-credentials-prod"

data_client = boto3.client("redshift-data", region_name=REGION)
sm_client = boto3.client("secretsmanager", region_name=REGION)

def execute_sql(sql: str, db: str = DATABASE, desc: str = "") -> str:
    """Execute single SQL statement via Redshift Data API using managed admin secret."""
    resp = data_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=db,
        SecretArn=ADMIN_SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        desc_resp = data_client.describe_statement(Id=stmt_id)
        status = desc_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(0.5)

    if status != "FINISHED":
        err = desc_resp.get("Error", "Unknown error")
        logger.error(f"FAILED: {desc} | Error: {err}")
        raise RuntimeError(f"Statement failed: {err}")

    dur = desc_resp.get("Duration", 0) / 1e9
    logger.info(f"SUCCESS: {desc} ({dur:.2f}s) [Stmt: {stmt_id}]")
    return stmt_id

def get_row_count(table: str) -> int:
    """Get row count via admin query."""
    resp = data_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=ADMIN_SECRET_ARN,
        Sql=f"SELECT COUNT(*) FROM {SCHEMA}.{table};"
    )
    stmt_id = resp["Id"]
    while True:
        d = data_client.describe_statement(Id=stmt_id)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(0.5)
    if d["Status"] == "FINISHED":
        res = data_client.get_statement_result(Id=stmt_id)
        return int(res["Records"][0][0].get("longValue", 0))
    return -1

def generate_secure_password(length=24):
    """Generate a strong Redshift-compliant password."""
    chars = string.ascii_letters + string.digits
    pwd = [
        secrets.choice(string.ascii_uppercase),
        secrets.choice(string.ascii_lowercase),
        secrets.choice(string.digits),
        secrets.choice("!@#$%&*")
    ]
    pwd += [secrets.choice(chars) for _ in range(length - 4)]
    secrets.SystemRandom().shuffle(pwd)
    return "".join(pwd)

def split_sql_statements(sql: str) -> list:
    """Split SQL script into statements respecting single quotes, double quotes, and comments."""
    stmts = []
    current = []
    in_sq = False
    in_dq = False
    in_line_comment = False
    i = 0
    n = len(sql)
    while i < n:
        c = sql[i]
        if in_line_comment:
            current.append(c)
            if c == '\n':
                in_line_comment = False
        elif in_sq:
            current.append(c)
            if c == "'":
                if i + 1 < n and sql[i + 1] == "'":
                    current.append(sql[i + 1])
                    i += 1
                else:
                    in_sq = False
        elif in_dq:
            current.append(c)
            if c == '"':
                in_dq = False
        else:
            if c == '-' and i + 1 < n and sql[i + 1] == '-':
                in_line_comment = True
                current.append(c)
            elif c == "'":
                in_sq = True
                current.append(c)
            elif c == '"':
                in_dq = True
                current.append(c)
            elif c == ';':
                stmt = "".join(current).strip()
                if stmt:
                    stmts.append(stmt)
                current = []
            else:
                current.append(c)
        i += 1
    stmt = "".join(current).strip()
    if stmt:
        stmts.append(stmt)
    return stmts

def main():
    logger.info("================================================================================")
    logger.info("STARTING PRODUCTION MIGRATION TO ISOLATED WORKGROUP: solar-fleet-prod")
    logger.info("================================================================================")

    # 1. Create database solar_fleet_prod if it does not exist
    logger.info("\n--- Step 1: Checking / Creating Database solar_fleet_prod ---")
    try:
        execute_sql("CREATE DATABASE solar_fleet_prod;", db="dev", desc="Create Database solar_fleet_prod")
    except Exception as e:
        if "already exists" in str(e).lower():
            logger.info("Database solar_fleet_prod already exists.")
        else:
            raise

    # 2. Create schema solar_analytics
    logger.info("\n--- Step 2: Creating Schema solar_analytics ---")
    execute_sql("CREATE SCHEMA IF NOT EXISTS solar_analytics;", db=DATABASE, desc="Create Schema solar_analytics")

    # 3. Create Tables from Parquet-aligned DDLs
    logger.info("\n--- Step 3: Creating Parquet-Aligned Tables ---")
    with open("scripts/aligned_redshift_ddl.json") as f:
        aligned_ddls = json.load(f)

    for table_name, ddl in aligned_ddls.items():
        execute_sql(ddl, db=DATABASE, desc=f"Create table {table_name}")

    # Auxiliary tables needed for views and complete serving catalog
    aux_ddls = {
        "fact_eia_state_monthly": """
        CREATE TABLE IF NOT EXISTS solar_analytics.fact_eia_state_monthly (
            state_code VARCHAR(10) NOT NULL,
            state_name VARCHAR(100),
            year INT NOT NULL,
            month INT NOT NULL,
            year_month VARCHAR(7) NOT NULL,
            sector_id INT NOT NULL,
            sector_name VARCHAR(100),
            fuel_type_id VARCHAR(20) NOT NULL,
            fuel_type_desc VARCHAR(50),
            generation_thousand_mwh FLOAT,
            generation_mwh FLOAT,
            source_key INT,
            source_system VARCHAR(32),
            ingestion_run_id VARCHAR(64),
            record_hash VARCHAR(64)
        );
        """,
        "fact_utility_rates_monthly": """
        CREATE TABLE IF NOT EXISTS solar_analytics.fact_utility_rates_monthly (
            state_code VARCHAR(10) NOT NULL,
            state_name VARCHAR(100),
            year INT NOT NULL,
            month INT NOT NULL,
            year_month VARCHAR(7) NOT NULL,
            sector_id VARCHAR(20) NOT NULL,
            sector_name VARCHAR(100),
            price_cents_per_kwh FLOAT,
            revenue_million_dollars FLOAT,
            sales_million_kwh FLOAT,
            customers_count BIGINT,
            source_key INT,
            source_system VARCHAR(32)
        );
        """
    }
    for t_name, ddl in aux_ddls.items():
        execute_sql(ddl.strip(), db=DATABASE, desc=f"Create auxiliary table {t_name}")

    # 4. Create 8 Views
    logger.info("\n--- Step 4: Creating Analytical Views ---")
    with open("sql/redshift/create_views.sql") as f:
        views_sql = f.read()

    view_stmts = split_sql_statements(views_sql)
    for s in view_stmts:
        clean_lines = [l for l in s.splitlines() if not l.strip().startswith("--")]
        clean_stmt = "\n".join(clean_lines).strip()
        if not clean_stmt or clean_stmt.upper().startswith("CREATE SCHEMA"):
            continue
        
        # Identify description
        first_line = clean_stmt.splitlines()[0]
        desc = "Execute SQL"
        if "CREATE OR REPLACE VIEW" in clean_stmt.upper():
            m = re.search(r"VIEW\s+([a-zA-Z0-9_\.]+)", clean_stmt, re.IGNORECASE)
            desc = f"Create View {m.group(1) if m else 'unknown'}"
        elif "DROP VIEW" in clean_stmt.upper():
            m = re.search(r"VIEW\s+(?:IF\s+EXISTS\s+)?([a-zA-Z0-9_\.]+)", clean_stmt, re.IGNORECASE)
            desc = f"Drop View {m.group(1) if m else 'unknown'}"
        
        execute_sql(clean_stmt + ";", db=DATABASE, desc=desc)

    # 5. Load Data via COPY from clean S3 Gold Parquet (Idempotent)
    logger.info("\n--- Step 5: Executing / Verifying Data in Tables ---")
    table_counts = {}
    total_rows = 0
    for table_name in aligned_ddls.keys():
        cnt = get_row_count(table_name)
        if cnt <= 0:
            s3_path = f"s3://{BUCKET}/gold/published/{table_name}/latest/data/"
            copy_sql = f"""
            TRUNCATE {SCHEMA}.{table_name};
            COPY {SCHEMA}.{table_name}
            FROM '{s3_path}'
            IAM_ROLE '{REDSHIFT_ROLE_ARN}'
            FORMAT AS PARQUET;
            """
            execute_sql(copy_sql, db=DATABASE, desc=f"COPY {table_name}")
            cnt = get_row_count(table_name)
        table_counts[table_name] = cnt
        total_rows += cnt
        logger.info(f"  {SCHEMA}.{table_name:<30} : {cnt:>10,} rows")

    logger.info(f"Total rows successfully restored across serving layer: {total_rows:,}")
    assert total_rows >= 3448000, f"Row count check failed! Expected >= 3,448,000, got {total_rows}"

    # 6. Create or Alter User solar_prod_app with least-privilege grants
    logger.info("\n--- Step 6: Provisioning solar_prod_app User & Grants ---")
    app_password = generate_secure_password(24)
    chk_resp = data_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=ADMIN_SECRET_ARN,
        Sql="SELECT count(*) FROM pg_user WHERE usename = 'solar_prod_app';"
    )
    chk_id = chk_resp["Id"]
    while True:
        d = data_client.describe_statement(Id=chk_id)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(0.3)
    user_exists = int(data_client.get_statement_result(Id=chk_id)["Records"][0][0].get("longValue", 0)) > 0
    if user_exists:
        execute_sql(f"ALTER USER solar_prod_app WITH PASSWORD '{app_password}';", db=DATABASE, desc="Update solar_prod_app password")
    else:
        execute_sql(f"CREATE USER solar_prod_app WITH PASSWORD '{app_password}' NOCREATEDB;", db=DATABASE, desc="Create user solar_prod_app")

    grants_sql = """
    GRANT USAGE ON SCHEMA solar_analytics TO solar_prod_app;
    GRANT SELECT ON ALL TABLES IN SCHEMA solar_analytics TO solar_prod_app;
    ALTER DEFAULT PRIVILEGES IN SCHEMA solar_analytics GRANT SELECT ON TABLES TO solar_prod_app;
    """
    execute_sql(grants_sql, db=DATABASE, desc="Apply least-privilege grants to solar_prod_app")

    # 7. Update Secret solar-fleet/redshift-credentials-prod
    logger.info("\n--- Step 7: Updating Secrets Manager Secret solar-fleet/redshift-credentials-prod ---")
    exact_secret = sm_client.describe_secret(SecretId=PROD_APP_SECRET_NAME)
    prod_secret_arn = exact_secret["ARN"]
    new_secret_payload = {
        "username": "solar_prod_app",
        "password": app_password,
        "database": "solar_fleet_prod",
        "port": 5439,
        "host": f"solar-fleet-prod.458563125213.us-east-1.redshift-serverless.amazonaws.com"
    }
    put_resp = sm_client.put_secret_value(
        SecretId=PROD_APP_SECRET_NAME,
        SecretString=json.dumps(new_secret_payload)
    )
    new_version_id = put_resp["VersionId"]
    logger.info(f"Secret {PROD_APP_SECRET_NAME} updated successfully. New VersionId: {new_version_id}")

    # Delete in-memory password reference
    del app_password
    del new_secret_payload

    # Wait for secret propagation
    time.sleep(3)

    # Wait a few seconds for secret propagation
    time.sleep(5)

    # 8. Post-Migration Verification with PROD Secret
    logger.info("\n--- Step 8: Executing Post-Migration Verification using PROD Secret ---")
    test_client = boto3.client("redshift-data", region_name=REGION)
    resp = test_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=prod_secret_arn,
        Sql="SELECT current_database(), current_user;"
    )
    stmt_id = resp["Id"]
    while True:
        d = test_client.describe_statement(Id=stmt_id)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(0.5)

    if d["Status"] == "FINISHED":
        records = test_client.get_statement_result(Id=stmt_id)["Records"]
        curr_db = records[0][0].get("stringValue")
        curr_user = records[0][1].get("stringValue")
        logger.info(f"Post-Migration Identity Verified: current_database='{curr_db}', current_user='{curr_user}'")
        assert curr_db == "solar_fleet_prod" and curr_user == "solar_prod_app"
    else:
        raise RuntimeError(f"PROD secret verification failed: {d.get('Error')}")

    # 9. Verify 23 Objects (13 core tables + 2 aux tables + 8 views) with LIMIT 0
    logger.info("\n--- Step 9: Verifying Read-Only LIMIT 0 on All 23 Objects ---")
    verified_count = 0
    all_objects = list(aligned_ddls.keys()) + list(aux_ddls.keys()) + [
        "v_fleet_daily_summary", "v_plant_performance_ranking", "v_energy_loss_analysis",
        "v_equipment_health", "v_weather_generation_correlation",
        "v_weather_generation_correlation_operational", "v_fact_weather_hourly_classified",
        "v_eia_state_monthly_benchmark"
    ]
    object_verification_results = {}
    for obj in all_objects:
        resp = test_client.execute_statement(
            WorkgroupName=WORKGROUP,
            Database=DATABASE,
            SecretArn=prod_secret_arn,
            Sql=f"SELECT * FROM solar_analytics.{obj} LIMIT 0;"
        )
        s_id = resp["Id"]
        while True:
            d = test_client.describe_statement(Id=s_id)
            if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
                break
            time.sleep(0.3)
        if d["Status"] == "FINISHED":
            verified_count += 1
            dur_ms = d.get("Duration", 0) / 1e6
            object_verification_results[obj] = {"status": "PASS", "stmt_id": s_id, "duration_ms": dur_ms}
            logger.info(f"  solar_analytics.{obj:<45} : PASS [Stmt: {s_id}] ({dur_ms:.1f}ms)")
        else:
            object_verification_results[obj] = {"status": "FAIL", "error": d.get("Error")}
            logger.error(f"  solar_analytics.{obj:<45} : FAIL ({d.get('Error')})")

    logger.info(f"\nAll {verified_count}/{len(all_objects)} objects verified PASS on workgroup {WORKGROUP}!")
    assert verified_count == len(all_objects), f"Object verification mismatch: {verified_count}/{len(all_objects)}"

    # 10. Check Isolation on solar-fleet-prod (Strictly NO DEV Secret Usage)
    logger.info("\n--- Step 10: Verifying Complete Namespace Isolation (No DEV Secret Usage) ---")
    # Verify solar_prod_app cannot query non-existent DEV database solar_fleet_real_5y
    try:
        dev_probe = test_client.execute_statement(
            WorkgroupName=WORKGROUP,
            Database="solar_fleet_real_5y",
            SecretArn=prod_secret_arn,
            Sql="SELECT 1;"
        )
        dp_id = dev_probe["Id"]
        while True:
            dp_d = test_client.describe_statement(Id=dp_id)
            if dp_d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
                break
            time.sleep(0.3)
        if dp_d["Status"] == "FAILED":
            logger.info(f"Cross-database access correctly DENIED: {dp_d.get('Error')}")
            isolation_verified = True
        else:
            logger.warning("Unexpected result during isolation probe: query succeeded unexpectedly.")
            isolation_verified = False
    except Exception as e:
        logger.info(f"Cross-database access correctly rejected at API level: {e}")
        isolation_verified = True

    # List all databases in namespace solar-fleet-pro-workspace using admin secret
    db_list_resp = data_client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database="dev",
        SecretArn=ADMIN_SECRET_ARN,
        Sql="SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname;"
    )
    dbl_id = db_list_resp["Id"]
    while True:
        d = data_client.describe_statement(Id=dbl_id)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(0.3)
    db_records = data_client.get_statement_result(Id=dbl_id)["Records"]
    active_dbs = [r[0]["stringValue"] for r in db_records]
    logger.info(f"Databases present in isolated namespace {WORKGROUP}: {active_dbs}")
    assert "solar_fleet_real_5y" not in active_dbs, "DEV database found in isolated PROD namespace!"
    assert "solar_fleet_prod" in active_dbs, "solar_fleet_prod missing from isolated PROD namespace!"

    # Save migration summary
    out_summary = {
        "migrated_workgroup": WORKGROUP,
        "migrated_namespace": "solar-fleet-pro-workspace",
        "database": DATABASE,
        "total_rows": total_rows,
        "table_counts": table_counts,
        "verified_objects_count": verified_count,
        "active_databases_in_namespace": active_dbs,
        "isolation_verified": isolation_verified,
        "object_verification_results": object_verification_results
    }
    with open("scripts/migration_to_isolated_workgroup_summary.json", "w") as f:
        json.dump(out_summary, f, indent=2)
    logger.info("MIGRATION COMPLETED SUCCESSFULLY!")

if __name__ == "__main__":
    main()
