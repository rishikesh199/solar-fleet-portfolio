"""
Redshift Baseline Verification Helper
Queries all 14 base serving tables and all 6 analytical views using Secrets Manager credentials.
"""
import time
import boto3

session = boto3.Session(region_name="us-east-1")
sm = session.client("secretsmanager")
rs = session.client("redshift-data")

WORKGROUP = "default-workgroup"
DATABASE = "dev"
SCHEMA = "solar_analytics"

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
        time.sleep(0.5)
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

tables = [
    'dim_date', 'dim_site', 'dim_system', 'dim_equipment',
    'dim_source', 'dim_geography', 'dim_weather_location',
    'bridge_site_weather_location', 'fact_generation_interval',
    'fact_weather_hourly', 'fact_plant_daily', 'fact_energy_loss',
    'fact_equipment_performance', 'fact_eia_state_monthly'
]

sql_tables = ' UNION ALL '.join([f"SELECT '{t}' as tbl, COUNT(*) as cnt FROM {SCHEMA}.{t}" for t in tables])
rows = run_query(sql_tables)
total = sum([r['cnt'] for r in rows])
print(f"REDSHIFT 14 BASE TABLES TOTAL: {total}")
for r in rows:
    print(f"  {r['tbl']}: {r['cnt']}")

views = [
    'v_eia_state_monthly_benchmark',
    'v_energy_loss_analysis',
    'v_equipment_health',
    'v_fleet_daily_summary',
    'v_plant_performance_ranking',
    'v_weather_generation_correlation'
]
print("\nREDSHIFT 6 ANALYTICAL VIEWS:")
for v in views:
    v_rows = run_query(f"SELECT COUNT(*) as cnt FROM {SCHEMA}.{v}")
    print(f"  {v}: {v_rows[0]['cnt']} rows")
