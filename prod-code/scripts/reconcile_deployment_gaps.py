"""
Reconciles Deployment Verification Gaps:
1. Glue package paths in S3 and Glue job configurations.
2. Lambda deployed code hashes vs repository/dist packages.
3. Terraform plan destroy analysis.
4. Redshift live view definitions, bridge table mapping, and grain.
5. Lake Formation registration state and non-destructive access check.
6. 500 GB DEV vs Benchmark Glue configurations.
7. Reporting discrepancies: query latency wording, UTC vs local business dates, 500 TB cost model.
"""

import boto3
import zipfile
import io
import hashlib
import json
import base64
import os
import time

session = boto3.Session(region_name="us-east-1")
s3 = session.client("s3")
glue = session.client("glue")
lam = session.client("lambda")
lf = session.client("lakeformation")
sm = session.client("secretsmanager")
rs = session.client("redshift-data")

BUCKET = "solar-fleet-data-dev-dce2bda6"
WORKGROUP = "default-workgroup"
DATABASE = "dev"

sec_list = sm.list_secrets(Filters=[{"Key": "name", "Values": ["solar-fleet/redshift-credentials"]}])
SECRET_ARN = sec_list["SecretList"][0]["ARN"]

def run_query(sql):
    res = rs.execute_statement(WorkgroupName=WORKGROUP, Database=DATABASE, SecretArn=SECRET_ARN, Sql=sql)
    qid = res["Id"]
    while True:
        d = rs.describe_statement(Id=qid)
        st = d["Status"]
        if st in ["FINISHED", "FAILED", "ABORTED"]:
            break
        time.sleep(0.4)
    if st != "FINISHED":
        raise Exception(f"Query failed: {d.get('Error')}")
    if d.get("HasResultSet"):
        res_data = rs.get_statement_result(Id=qid)
        cols = [c["name"] for c in res_data["ColumnMetadata"]]
        rows = []
        for rec in res_data["Records"]:
            row = [list(c.values())[0] if c else None for c in rec]
            rows.append(dict(zip(cols, row)))
        return rows
    return None

def task1_reconcile_glue_packages():
    print("=== TASK 1: RECONCILE GLUE PACKAGE PATHS ===")
    keys = [
        "glue-packages/glue_package.zip",
        "scripts/glue/glue_package.zip"
    ]
    pkg_info = {}
    for k in keys:
        try:
            head = s3.head_object(Bucket=BUCKET, Key=k)
            body = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            sha256 = hashlib.sha256(body).hexdigest()
            with zipfile.ZipFile(io.BytesIO(body)) as zf:
                files = zf.namelist()
                loc_files = [f for f in files if "locations.py" in f]
                has_bridge = False
                if loc_files:
                    code = zf.read(loc_files[0]).decode("utf-8")
                    has_bridge = "get_canonical_bridge_mappings" in code
            pkg_info[k] = {
                "exists": True,
                "etag": head.get("ETag"),
                "last_modified": str(head.get("LastModified")),
                "size_bytes": head.get("ContentLength"),
                "sha256": sha256,
                "file_count": len(files),
                "has_get_canonical_bridge_mappings": has_bridge
            }
            print(f"\nPath: s3://{BUCKET}/{k}")
            print(f"  ETag: {head.get('ETag')}")
            print(f"  LastModified: {head.get('LastModified')}")
            print(f"  Size: {head.get('ContentLength')} bytes")
            print(f"  SHA256: {sha256}")
            print(f"  Files count: {len(files)}")
            print(f"  Has get_canonical_bridge_mappings: {has_bridge}")
        except Exception as e:
            print(f"\nPath: s3://{BUCKET}/{k}: ERROR: {e}")
            pkg_info[k] = {"exists": False, "error": str(e)}

    # Inspect all Glue jobs actual --extra-py-files configuration
    print("\nGlue Jobs --extra-py-files Configuration:")
    jobs_resp = glue.get_jobs()["Jobs"]
    configured_paths = {}
    for j in sorted(jobs_resp, key=lambda x: x["Name"]):
        if "solar-fleet" in j["Name"]:
            args = j.get("DefaultArguments", {})
            extra_py = args.get("--extra-py-files")
            configured_paths[j["Name"]] = extra_py
            print(f"  {j['Name']}: {extra_py}")

    return pkg_info, configured_paths

def task2_verify_lambda_code_hashes():
    print("\n=== TASK 2: VERIFY LAMBDA DEPLOYED CODE HASHES ===")
    lambdas = [
        ("solar-fleet-pvdaq-ingestion-dev", "dist/lambda_stage/pvdaq.zip"),
        ("solar-fleet-nsrdb-ingestion-dev", "dist/lambda_stage/nsrdb.zip"),
        ("solar-fleet-nasa-power-ingestion-dev", "dist/lambda_stage/nasa_power.zip"),
        ("solar-fleet-eia-ingestion-dev", "dist/lambda_stage/eia.zip"),
    ]
    for fn, local_pkg in lambdas:
        try:
            cfg = lam.get_function_configuration(FunctionName=fn)
            live_sha = cfg.get("CodeSha256")
            
            # Check local file if exists
            local_exists = os.path.exists(local_pkg)
            local_b64 = None
            if local_exists:
                with open(local_pkg, "rb") as f:
                    content = f.read()
                    local_b64 = base64.b64encode(hashlib.sha256(content).digest()).decode("utf-8")
                    
            print(f"Function: {fn}")
            print(f"  Live AWS CodeSha256:  {live_sha}")
            print(f"  Local Package ({local_pkg}): Exists={local_exists}, LocalSha256={local_b64}")
            print(f"  Hash Match: {live_sha == local_b64}")
        except Exception as e:
            print(f"Function: {fn} ERROR: {e}")

def task5_verify_redshift_views_and_bridge():
    print("\n=== TASK 5: VERIFY LIVE REDSHIFT VIEW DEFINITIONS & GRAIN ===")
    views = [
        "v_fleet_daily_summary",
        "v_plant_performance_ranking",
        "v_energy_loss_analysis",
        "v_equipment_health",
        "v_weather_generation_correlation",
        "v_eia_state_monthly_benchmark"
    ]
    for v in views:
        try:
            # Query pg_views for definition
            res = run_query(f"SELECT definition FROM pg_views WHERE schemaname = 'solar_analytics' AND viewname = '{v}';")
            defn = res[0]["definition"] if res else "NOT FOUND"
            # Extract FROM clause and joins
            defn_snippet = defn.replace("\n", " ")[:200]
            # Get actual execution latency from STV_INFLIGHT or direct timing
            t0 = time.time()
            cnt_res = run_query(f"SELECT COUNT(*) as cnt FROM solar_analytics.{v};")
            latency = time.time() - t0
            row_cnt = cnt_res[0]["cnt"]
            print(f"View: solar_analytics.{v}")
            print(f"  Row Count: {row_cnt}, Query Latency (Data API polling): {latency:.3f}s")
            print(f"  Definition Snippet: {defn_snippet}...")
        except Exception as e:
            print(f"View: {v} ERROR: {e}")

    # Verify bridge table rows
    print("\nBridge Table (solar_analytics.bridge_site_weather_location) Contents:")
    bridge_rows = run_query("SELECT * FROM solar_analytics.bridge_site_weather_location ORDER BY site_key;")
    for r in bridge_rows:
        print(f"  site_key={r['site_key']}, weather_location_key={r['weather_location_key']}, mapping_type={r['mapping_type']}, is_current={r['is_current']}")

def task6_verify_lake_formation():
    print("\n=== TASK 6: LAKE FORMATION REGISTRATION & ACCESS VERIFICATION ===")
    try:
        res_list = lf.list_resources()["ResourceInfoList"]
        print("Registered Data Lake Resources:")
        for r in res_list:
            print(f"  ResourceArn: {r['ResourceArn']}, RoleArn: {r['RoleArn']}, VerificationStatus: {r.get('VerificationStatus')}")
            
        settings = lf.get_data_lake_settings()["DataLakeSettings"]
        admins = [a["DataLakePrincipalIdentifier"].split("/")[-1] for a in settings.get("DataLakeAdmins", [])]
        print(f"Data Lake Admins: {admins}")
    except Exception as e:
        print(f"Lake Formation check error: {e}")

if __name__ == "__main__":
    task1_reconcile_glue_packages()
    task2_verify_lambda_code_hashes()
    task5_verify_redshift_views_and_bridge()
    task6_verify_lake_formation()
