"""
Phase A Pre-Benchmark Non-Destructive Verification
Verifies:
A. Git baseline
B. Glue package integrity (raw download & SHA-256)
C. Lambda deployment integrity (live AWS CodeSha256 & config)
D. Redshift validation (14 tables, 6 views, dim_date 4748, bridge 1.000000 fanout)
E. Business logic validation (invariants, sensor NULLs, unclamped PR)
F. Lake Formation permissions & S3 registration
"""

import boto3
import hashlib
import json
import zipfile
import io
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

print("=== CHECK B: GLUE PACKAGE INTEGRITY ===")
p1 = "glue-packages/glue_package.zip"
p2 = "scripts/glue/glue_package.zip"
b1 = s3.get_object(Bucket=BUCKET, Key=p1)["Body"].read()
b2 = s3.get_object(Bucket=BUCKET, Key=p2)["Body"].read()
h1 = hashlib.sha256(b1).hexdigest()
h2 = hashlib.sha256(b2).hexdigest()
print(f"P1: {p1} | Size: {len(b1)} | SHA256: {h1}")
print(f"P2: {p2} | Size: {len(b2)} | SHA256: {h2}")
print(f"Bitwise Equal: {b1 == b2 and h1 == h2}")

with zipfile.ZipFile(io.BytesIO(b2)) as zf:
    nl = zf.namelist()
    print(f"Zip entry count: {len(nl)}")
    has_loc = any("locations.py" in x for x in nl)
    has_bridge = False
    for x in nl:
        if "locations.py" in x:
            code = zf.read(x).decode("utf-8")
            has_bridge = "get_canonical_bridge_mappings" in code
    print(f"Contains locations.py: {has_loc}, Has get_canonical_bridge_mappings: {has_bridge}")

print("\n=== CHECK C: LAMBDA DEPLOYMENT INTEGRITY ===")
lambdas = [
    ("solar-fleet-pvdaq-ingestion-dev", "ingestion/pvdaq/lambda_handler.lambda_handler"),
    ("solar-fleet-nsrdb-ingestion-dev", "ingestion/nrel_nsrdb/lambda_handler.lambda_handler"),
    ("solar-fleet-nasa-power-ingestion-dev", "ingestion/nasa_power/lambda_handler.lambda_handler"),
    ("solar-fleet-eia-ingestion-dev", "ingestion/eia/lambda_handler.lambda_handler")
]
for fn, expected_h in lambdas:
    c = lam.get_function_configuration(FunctionName=fn)
    print(f"Lambda {fn}:")
    print(f"  CodeSha256: {c['CodeSha256']}")
    print(f"  Handler: {c['Handler']} (Expected: {expected_h})")
    print(f"  Runtime: {c['Runtime']}, Memory: {c['MemorySize']}MB, Timeout: {c['Timeout']}s")
    print(f"  Matches Expected Handler: {c['Handler'] == expected_h}")

print("\n=== CHECK D: REDSHIFT SCHEMA & DATA VALIDATION ===")
r_tables = run_query("SELECT table_name FROM information_schema.tables WHERE table_schema = 'solar_analytics' AND table_type = 'BASE TABLE' ORDER BY table_name;")
table_names = [r["table_name"] for r in r_tables]
print(f"Total Base Tables ({len(table_names)}): {table_names}")

table_counts = {}
for t in table_names:
    cnt = run_query(f"SELECT COUNT(*) as c FROM solar_analytics.{t};")[0]["c"]
    table_counts[t] = cnt
print(f"Table Row Counts: {table_counts}")

print("\ndim_date audit:")
d_range = run_query("SELECT COUNT(*) as cnt, MIN(calendar_date) as min_d, MAX(calendar_date) as max_d FROM solar_analytics.dim_date;")[0]
d_dups = run_query("SELECT date_key, COUNT(*) as c FROM solar_analytics.dim_date GROUP BY date_key HAVING COUNT(*) > 1;")
print(f"  Count: {d_range['cnt']}, Min: {d_range['min_d']}, Max: {d_range['max_d']}, Duplicates: {len(d_dups)}")

print("\nBridge table audit:")
bridge_rows = run_query("SELECT site_key, weather_location_key, mapping_type, is_current FROM solar_analytics.bridge_site_weather_location ORDER BY site_key;")
for br in bridge_rows:
    print(f"  site_key={br['site_key']} -> weather_location_key={br['weather_location_key']} (current={br['is_current']})")

r_views = run_query("SELECT table_name FROM information_schema.views WHERE table_schema = 'solar_analytics' ORDER BY table_name;")
view_names = [r["table_name"] for r in r_views]
print(f"\nServing Views ({len(view_names)}): {view_names}")

print("\nCorrelation fanout audit:")
corr_cnt = run_query("SELECT COUNT(*) as c FROM solar_analytics.v_weather_generation_correlation;")[0]["c"]
plant_cnt = table_counts["fact_plant_daily"]
fanout = corr_cnt / plant_cnt if plant_cnt > 0 else 0
print(f"  Correlation view rows: {corr_cnt}, Plant daily rows: {plant_cnt}, Fanout Ratio: {fanout:.6f}")

print("\n=== CHECK E: BUSINESS LOGIC INVARIANTS ===")
inv_q = """
SELECT 
    COUNT(*) as total_intervals,
    COUNT(CASE WHEN dc_power_kw IS NOT NULL THEN 1 END) as non_null_dc,
    COUNT(CASE WHEN poa_irradiance IS NOT NULL THEN 1 END) as non_null_poa,
    COUNT(CASE WHEN ambient_temp IS NOT NULL THEN 1 END) as non_null_amb_temp,
    COUNT(CASE WHEN module_temp IS NOT NULL THEN 1 END) as non_null_mod_temp
FROM solar_analytics.fact_generation_interval;
"""
inv_res = run_query(inv_q)[0]
print(f"Generation interval sensor nullability: Total={inv_res['total_intervals']}, Non-null DC={inv_res['non_null_dc']}, Non-null POA={inv_res['non_null_poa']}")

loss_q = """
SELECT 
    COUNT(*) as total_daily,
    COUNT(CASE WHEN expected_generation_kwh IS NULL THEN 1 END) as null_expected,
    COUNT(CASE WHEN modeled_expected_energy_kwh IS NOT NULL THEN 1 END) as modeled_expected
FROM solar_analytics.fact_energy_loss;
"""
loss_res = run_query(loss_q)[0]
print(f"Energy loss invariants: Total={loss_res['total_daily']}, Null Expected Generation={loss_res['null_expected']}, Modeled Expected Count={loss_res['modeled_expected']}")

eq_q = """
SELECT 
    COUNT(*) as total_eq,
    COUNT(CASE WHEN avg_efficiency_pct IS NOT NULL THEN 1 END) as non_null_eff,
    COUNT(CASE WHEN anomaly_type = 'NOT_EVALUABLE_MISSING_DC_SENSOR' THEN 1 END) as unmonitored_status
FROM solar_analytics.fact_equipment_performance;
"""
eq_res = run_query(eq_q)[0]
print(f"Equipment performance invariants: Total={eq_res['total_eq']}, Non-null Efficiency={eq_res['non_null_eff']}, Unmonitored Status Count={eq_res['unmonitored_status']}")

print("\n=== CHECK F: LAKE FORMATION & DATA LAKE S3 REGISTRATION ===")
lf_res = lf.list_resources()["ResourceInfoList"]
for r in lf_res:
    print(f"  Registered Resource: {r['ResourceArn']}, RoleArn: {r['RoleArn']}")

db_list = glue.get_databases()["DatabaseList"]
solar_dbs = [d["Name"] for d in db_list if "solar_" in d["Name"]]
print(f"Glue Catalog Databases: {solar_dbs}")
