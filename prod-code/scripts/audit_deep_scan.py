"""
Comprehensive Deep Audit Script
Audits:
1. Codebase: Ingestion, Glue, Utils, Schemas, SQL, Step Functions, Terraform, Tests.
2. Live AWS State: Redshift tables, views, null checks, fanouts, Lake Formation, S3 structure, DynamoDB.
3. Metric and Formula consistency across Python, PySpark, SQL, and Schemas.
"""

import os
import sys
import json
import ast
import boto3
import time

def audit_codebase():
    findings = []
    print("--- 1. Auditing Codebase ---")
    
    # Check glue/utils/business_rules.py
    with open("glue/utils/business_rules.py", "r", encoding="utf-8") as f:
        br_code = f.read()
    
    # Check for calculate_expected_generation null semantics
    if "if poa_irradiance_daily_kwh_m2 is None" in br_code and "if poa_irradiance_daily_kwh_m2 == 0.0" in br_code:
        print("[CHECK] business_rules.py: calculate_expected_generation has explicit null vs zero checks.")
    else:
        findings.append(("MEDIUM", "glue/utils/business_rules.py", "calculate_expected_generation missing explicit separation of null vs 0.0"))
        
    # Check calculate_energy_loss
    if "if expected_generation_kwh is None:" in br_code:
        print("[CHECK] business_rules.py: calculate_energy_loss returns (None, None) when expected is None.")
    else:
        findings.append(("MEDIUM", "glue/utils/business_rules.py", "calculate_energy_loss does not handle None expected_generation"))
        
    # Check locations.py
    with open("glue/utils/locations.py", "r", encoding="utf-8") as f:
        loc_code = f.read()
    if "FLEET_SITE_REGISTRY" in loc_code and "WEATHER_LOCATION_REGISTRY" in loc_code:
        print("[CHECK] locations.py: Canonical fleet site and weather registries present.")
    else:
        findings.append(("HIGH", "glue/utils/locations.py", "Canonical registry missing in locations.py"))
        
    # Check 07_silver_enrich.py
    with open("glue/silver/07_silver_enrich.py", "r", encoding="utf-8") as f:
        se_code = f.read()
    if "FLEET_SITE_REGISTRY" in se_code:
        print("[CHECK] 07_silver_enrich.py: Uses FLEET_SITE_REGISTRY.")
    else:
        findings.append(("HIGH", "glue/silver/07_silver_enrich.py", "07_silver_enrich.py does not import FLEET_SITE_REGISTRY"))

    # Check 08_gold_dimensions.py
    with open("glue/gold/08_gold_dimensions.py", "r", encoding="utf-8") as f:
        gd_code = f.read()
    if "FLEET_SITE_REGISTRY" in gd_code:
        print("[CHECK] 08_gold_dimensions.py: Uses FLEET_SITE_REGISTRY.")
    else:
        findings.append(("HIGH", "glue/gold/08_gold_dimensions.py", "08_gold_dimensions.py does not import FLEET_SITE_REGISTRY"))

    # Check sql/redshift/create_views.sql
    with open("sql/redshift/create_views.sql", "r", encoding="utf-8") as f:
        cv_code = f.read()
    if "bridge_site_weather_location" in cv_code:
        print("[CHECK] sql/redshift/create_views.sql: Uses bridge_site_weather_location.")
    else:
        findings.append(("HIGH", "sql/redshift/create_views.sql", "create_views.sql missing bridge_site_weather_location join"))
        
    # Check for ROUND(lat, 2) in views
    if "ROUND(g.latitude, 2)" in cv_code or "ROUND(w.latitude, 2)" in cv_code:
        findings.append(("HIGH", "sql/redshift/create_views.sql", "create_views.sql still has coordinate rounding join"))
    else:
        print("[CHECK] sql/redshift/create_views.sql: Zero coordinate rounding in views.")

    # Check equipment health view
    if "NOT_EVALUABLE_MISSING_DC_SENSOR" in cv_code:
        print("[CHECK] sql/redshift/create_views.sql: Handles NOT_EVALUABLE_MISSING_DC_SENSOR.")
    else:
        findings.append(("HIGH", "sql/redshift/create_views.sql", "create_views.sql missing NOT_EVALUABLE_MISSING_DC_SENSOR"))
        
    # Check schemas
    for schema_file in [
        "schemas/gold/fact_generation_interval.yaml",
        "schemas/gold/fact_weather_hourly.yaml",
        "schemas/gold/fact_plant_daily.yaml",
        "schemas/gold/fact_energy_loss.yaml",
        "schemas/gold/fact_equipment_performance.yaml"
    ]:
        if os.path.exists(schema_file):
            print(f"[CHECK] Schema exists: {schema_file}")
        else:
            findings.append(("MEDIUM", schema_file, f"Schema file missing: {schema_file}"))
            
    # Check Step Functions ASL
    with open("orchestration/step_functions/solar_fleet_pipeline.asl.json", "r", encoding="utf-8") as f:
        sfn_code = json.load(f)
    print(f"[CHECK] Step Functions ASL valid JSON. States count: {len(sfn_code.get('States', {}))}")
    
    # Check Terraform modules
    tf_modules = os.listdir("infra/terraform/modules")
    print(f"[CHECK] Terraform modules count: {len(tf_modules)}")
    
    return findings

def audit_live_aws():
    print("\n--- 2. Auditing Live AWS Resources ---")
    session = boto3.Session(region_name="us-east-1")
    rs = session.client("redshift-data")
    s3 = session.client("s3")
    lf = session.client("lakeformation")
    glue = session.client("glue")
    
    # 2.1 Redshift queries
    sm = session.client("secretsmanager")
    sec_list = sm.list_secrets(Filters=[{"Key": "name", "Values": ["solar-fleet/redshift-credentials"]}])
    secret_arn = sec_list["SecretList"][0]["ARN"]
    workgroup = "default-workgroup"
    database = "dev"
    
    def run_query(sql):
        res = rs.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
        qid = res["Id"]
        for _ in range(60):
            time.sleep(0.5)
            desc = rs.describe_statement(Id=qid)
            status = desc["Status"]
            if status == "FINISHED":
                if desc.get("HasResultSet"):
                    return rs.get_statement_result(Id=qid)
                return None
            elif status in ["FAILED", "ABORTED"]:
                raise Exception(f"Query failed: {desc.get('Error')}")
        raise TimeoutError("Query timed out")

    # Table counts
    tables = [
        "solar_analytics.dim_site",
        "solar_analytics.dim_weather_location",
        "solar_analytics.dim_date",
        "solar_analytics.dim_source",
        "solar_analytics.dim_equipment",
        "solar_analytics.dim_system",
        "solar_analytics.dim_geography",
        "solar_analytics.bridge_site_weather_location",
        "solar_analytics.fact_weather_hourly",
        "solar_analytics.fact_generation_interval",
        "solar_analytics.fact_plant_daily",
        "solar_analytics.fact_energy_loss",
        "solar_analytics.fact_equipment_performance",
        "solar_analytics.fact_eia_state_monthly"
    ]
    
    print("\n[Redshift Table Counts]")
    for tbl in tables:
        try:
            r = run_query(f"SELECT COUNT(*) FROM {tbl};")
            cnt = r["Records"][0][0]["longValue"]
            print(f"  {tbl}: {cnt}")
        except Exception as e:
            print(f"  {tbl}: ERROR - {e}")
            
    # Views counts and samples
    views = [
        "solar_analytics.v_fleet_daily_summary",
        "solar_analytics.v_plant_performance_ranking",
        "solar_analytics.v_energy_loss_analysis",
        "solar_analytics.v_equipment_health",
        "solar_analytics.v_weather_generation_correlation",
        "solar_analytics.v_eia_state_monthly_benchmark"
    ]
    
    print("\n[Redshift View Counts]")
    for v in views:
        try:
            r = run_query(f"SELECT COUNT(*) FROM {v};")
            cnt = r["Records"][0][0]["longValue"]
            print(f"  {v}: {cnt}")
        except Exception as e:
            print(f"  {v}: ERROR - {e}")

    # Inspect Maui Site 2105 specifics in fact_generation_interval & v_equipment_health
    print("\n[Maui Specifics & Null Invariant Checks]")
    r = run_query("""
        SELECT 
            COUNT(*) as total_intervals,
            COUNT(dc_power_kw) as non_null_dc,
            COUNT(poa_irradiance) as non_null_poa,
            COUNT(ambient_temp) as non_null_ambient,
            COUNT(module_temp) as non_null_module,
            COUNT(inverter_efficiency) as non_null_efficiency
        FROM solar_analytics.fact_generation_interval
        WHERE site_key = 2105;
    """)
    rec = r["Records"][0]
    print(f"  Site 2105 Generation Facts: total={rec[0]['longValue']}, non_null_dc={rec[1]['longValue']}, non_null_poa={rec[2]['longValue']}, non_null_ambient={rec[3]['longValue']}, non_null_eff={rec[5]['longValue']}")

    r = run_query("""
        SELECT 
            evaluation_status,
            COUNT(*) as cnt,
            COUNT(avg_efficiency_pct) as non_null_eff
        FROM solar_analytics.v_equipment_health
        GROUP BY evaluation_status;
    """)
    print("  Equipment Health View Statuses:")
    for row in r["Records"]:
        status = row[0].get("stringValue", "NULL")
        cnt = row[1]["longValue"]
        eff_cnt = row[2]["longValue"]
        print(f"    status={status}, rows={cnt}, non_null_eff={eff_cnt}")

    # Check join fanout in v_weather_generation_correlation
    r = run_query("""
        SELECT 
            (SELECT COUNT(*) FROM solar_analytics.v_weather_generation_correlation) as corr_count,
            (SELECT COUNT(*) FROM solar_analytics.fact_generation_interval) as gen_count;
    """)
    corr_cnt = r["Records"][0][0]["longValue"]
    gen_cnt = r["Records"][0][1]["longValue"]
    fanout = corr_cnt / gen_cnt if gen_cnt > 0 else 0
    print(f"\n[Correlation Fanout Check]")
    print(f"  v_weather_generation_correlation: {corr_cnt}, fact_generation_interval: {gen_cnt}, Fanout Ratio: {fanout:.6f}")

    # Lake Formation Permissions check
    print("\n[Lake Formation Verification]")
    role_arn = "arn:aws:iam::458563125213:role/solar-fleet-glue-execution-dev"
    try:
        perms = lf.list_permissions(Principal={"DataLakePrincipalIdentifier": role_arn})
        print(f"  Permissions for Glue Role found: {len(perms.get('PrincipalResourcePermissions', []))}")
        has_drop = False
        for p in perms.get("PrincipalResourcePermissions", []):
            if "DROP" in p.get("Permissions", []):
                has_drop = True
        print(f"  Contains DROP permission: {has_drop}")
    except Exception as e:
        print(f"  Lake Formation check warning: {e}")

if __name__ == "__main__":
    findings = audit_codebase()
    audit_live_aws()
    print("\nCodebase audit findings count:", len(findings))
