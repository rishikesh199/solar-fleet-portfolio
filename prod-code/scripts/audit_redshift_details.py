"""Redshift Data API Forensic Audit & Access Control Preparation.
Inspects statement history, database inventory, and generates the
PROD database access-control cutover manifest.
"""
import json
import boto3

session = boto3.Session(region_name="us-east-1")
rs_data = session.client("redshift-data")
rs_serverless = session.client("redshift-serverless")

print("=" * 80)
print("REDSHIFT FORENSIC AUDIT & DATABASE INVENTORY")
print("=" * 80)

# 1. Statement Forensics for 0050a8be-eef3-4aa9-a286-3fe83404bac1
stmt_id = "0050a8be-eef3-4aa9-a286-3fe83404bac1"
try:
    desc = rs_data.describe_statement(Id=stmt_id)
    print(f"Statement ID: {stmt_id}")
    print(f"  Status:       {desc.get('Status')}")
    print(f"  Query:        {desc.get('QueryString')}")
    print(f"  Database:     {desc.get('Database')}")
    print(f"  Workgroup:    {desc.get('WorkgroupName')}")
    print(f"  CreatedAt:    {desc.get('CreatedAt')}")
    print(f"  Error:        {desc.get('Error')}")
except Exception as e:
    print(f"Error describing statement: {e}")

# 2. Database Inventory on default-workgroup
dbs = rs_data.list_databases(WorkgroupName="default-workgroup", Database="dev")["Databases"]
print(f"\nLive Database Inventory on 'default-workgroup': {dbs}")
print(f"  DEV Database ('solar_fleet_real_5y') exists: {'solar_fleet_real_5y' in dbs}")
print(f"  PROD Target Database ('solar_fleet_prod') exists: {'solar_fleet_prod' in dbs}")

# 3. Workgroup & Namespace inspection
try:
    wg = rs_serverless.get_workgroup(workgroupName="default-workgroup")["workgroup"]
    print(f"\nWorkgroup Name: {wg['workgroupName']}")
    print(f"  Status:         {wg['status']}")
    print(f"  BaseCapacity:   {wg.get('baseCapacity')} RPU")
    print(f"  NamespaceName:  {wg.get('namespaceName')}")
    ns = rs_serverless.get_namespace(namespaceName=wg['namespaceName'])["namespace"]
    print(f"Namespace Name: {ns['namespaceName']}")
    print(f"  AdminUsername:  {ns.get('adminUsername')}")
    print(f"  KmsKeyId:       {ns.get('kmsKeyId')}")
except Exception as e:
    print(f"Error getting workgroup/namespace: {e}")

# 4. List recent statements on workgroup
print("\nRecent Statements on 'default-workgroup':")
stmts = rs_data.list_statements(WorkgroupName="default-workgroup", MaxResults=10)["Statements"]
for s in stmts:
    print(f"  ID: {s['Id']} | Status: {s['Status']} | Query: {s.get('QueryString', '')[:60]}... | DB: {s.get('Database')}")

redshift_audit_data = {
    "failed_statement": {
        "id": stmt_id,
        "status": desc.get("Status"),
        "error": desc.get("Error"),
        "query": desc.get("QueryString"),
        "created_at": str(desc.get("CreatedAt")),
        "database": desc.get("Database"),
        "workgroup": desc.get("WorkgroupName")
    },
    "databases_present": dbs,
    "workgroup_metadata": {
        "workgroup_name": wg.get("workgroupName"),
        "status": wg.get("status"),
        "base_capacity": wg.get("baseCapacity"),
        "namespace_name": wg.get("namespaceName")
    }
}

with open("scripts/redshift_audit_dump.json", "w") as f:
    json.dump(redshift_audit_data, f, indent=2)

print("\nSaved Redshift audit dump to scripts/redshift_audit_dump.json")
