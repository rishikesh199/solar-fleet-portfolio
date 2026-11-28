"""Deploy Redshift schemas, dimensions, facts, and views via Redshift Data API."""
import os
import sys
import time
import boto3

WORKGROUP_NAME = "default-workgroup"
DATABASE_NAME = "dev"
REGION = "us-east-1"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"

SQL_FILES = [
    "sql/redshift/create_dimensions.sql",
    "sql/redshift/create_facts.sql",
    "sql/redshift/create_views.sql"
]


def split_sql_statements(sql_text: str) -> list:
    """Split SQL text into individual executable statements."""
    statements = []
    current_stmt = []
    
    for line in sql_text.splitlines():
        trimmed = line.strip()
        # Skip pure comment lines
        if trimmed.startswith("--") and not current_stmt:
            continue
        
        current_stmt.append(line)
        if trimmed.endswith(";"):
            stmt = "\n".join(current_stmt).strip()
            if stmt:
                statements.append(stmt)
            current_stmt = []
            
    if current_stmt:
        stmt = "\n".join(current_stmt).strip()
        if stmt:
            statements.append(stmt)
            
    return statements


def execute_sql(client, sql: str, desc: str = ""):
    """Execute a single SQL statement and wait for completion."""
    print(f"Executing: {desc or sql[:60]}...")
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP_NAME,
        Database=DATABASE_NAME,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    
    while True:
        status_resp = client.describe_statement(Id=stmt_id)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
        
    if status != "FINISHED":
        error = status_resp.get("Error", "Unknown error")
        print(f"FAILED: {desc}\nError: {error}\nSQL:\n{sql}")
        raise RuntimeError(f"Statement failed with status {status}: {error}")
        
    duration = status_resp.get('Duration', 0) / 1e9
    print(f"SUCCESS: {desc or sql[:60]} (Duration: {duration:.2f}s)")


def main():
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    client = boto3.client("redshift-data", region_name=REGION)
    
    print("=== Deploying Redshift Objects to default-workgroup / dev ===")
    
    for rel_path in SQL_FILES:
        full_path = os.path.join(base_dir, rel_path)
        print(f"\n--- Processing {rel_path} ---")
        if not os.path.exists(full_path):
            print(f"ERROR: File not found: {full_path}")
            sys.exit(1)
            
        with open(full_path, "r", encoding="utf-8") as f:
            content = f.read()
            
        stmts = split_sql_statements(content)
        print(f"Found {len(stmts)} statements in {rel_path}.")
        
        for i, stmt in enumerate(stmts, 1):
            # Extract first line for description
            first_line = [l.strip() for l in stmt.splitlines() if l.strip() and not l.strip().startswith("--")][0]
            execute_sql(client, stmt, f"[{i}/{len(stmts)}] {first_line}")
            
    # Grant permissions to IAM user for transparency
    print("\n--- Granting schema permissions to IAM role ---")
    try:
        execute_sql(client, 'GRANT ALL ON SCHEMA solar_analytics TO "IAM:solar-fleet-dev-admin";', "Grant schema access")
        execute_sql(client, 'GRANT ALL ON ALL TABLES IN SCHEMA solar_analytics TO "IAM:solar-fleet-dev-admin";', "Grant tables access")
    except Exception as grant_err:
        print(f"Note on grants: {grant_err}")

    print("\n=== All Redshift DDLs and Views successfully deployed! ===")


if __name__ == "__main__":
    main()
