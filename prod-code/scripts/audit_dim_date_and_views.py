import boto3
import time
import json

rs_data = boto3.client('redshift-data', region_name='us-east-1')
workgroup = 'default-workgroup'
database = 'dev'
secret_arn = 'arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj'

def run_query(sql):
    res = rs_data.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
    q_id = res['Id']
    while True:
        status = rs_data.describe_statement(Id=q_id)
        st = status['Status']
        if st in ['FINISHED', 'FAILED', 'ABORTED']:
            break
        time.sleep(0.5)
    if st == 'FINISHED':
        if status.get('HasResultSet'):
            return rs_data.get_statement_result(Id=q_id)
        return 'SUCCESS_NO_RESULT'
    else:
        raise Exception(f"Query failed: {status.get('Error')}")

print('--- DIM_DATE LIVE INSPECTION ---')
r1 = run_query("SELECT COUNT(*), MIN(calendar_date), MAX(calendar_date) FROM solar_analytics.dim_date;")
for row in r1['Records']:
    print('dim_date count, min, max:', [list(c.values())[0] for c in row])

r2 = run_query("SELECT date_key, COUNT(*) as cnt FROM solar_analytics.dim_date GROUP BY date_key HAVING COUNT(*) > 1;")
print('Duplicate date_key count:', len(r2['Records']))

r3 = run_query("SELECT DATEDIFF(day, MIN(calendar_date)::DATE, MAX(calendar_date)::DATE) + 1 FROM solar_analytics.dim_date;")
print('Days between min and max date + 1:', [list(c.values())[0] for c in r3['Records'][0]])

print('\n--- ALL VIEWS IN SOLAR_ANALYTICS ---')
views_query = "SELECT table_name FROM information_schema.views WHERE table_schema = 'solar_analytics' ORDER BY table_name;"
rv = run_query(views_query)
views = [list(r[0].values())[0] for r in rv['Records']]
print('Views found in solar_analytics:', views)

print('\n--- VIEW DEFINITIONS FOR EIA VIEWS ---')
for v in views:
    if 'eia' in v:
        vdef_q = f"SELECT definition FROM pg_views WHERE schemaname = 'solar_analytics' AND viewname = '{v}';"
        vdef = run_query(vdef_q)
        print(f"View {v} definition:")
        if vdef['Records']:
            print(list(vdef['Records'][0][0].values())[0])

print('\n--- REPO SQL VIEW DEFINITIONS ---')
import os
sql_file = 'sql/redshift/create_views.sql'
if os.path.exists(sql_file):
    with open(sql_file, 'r') as f:
        content = f.read()
    print(f"File {sql_file} contains:")
    for line in content.splitlines():
        if 'CREATE OR REPLACE VIEW' in line.upper() or 'CREATE VIEW' in line.upper():
            print("  ", line.strip())
