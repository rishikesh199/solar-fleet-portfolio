import boto3
import time

sm = boto3.client('secretsmanager', region_name='us-east-1')
sec_list = sm.list_secrets(Filters=[{'Key': 'name', 'Values': ['solar-fleet/redshift-credentials']}])
secret_arn = sec_list['SecretList'][0]['ARN']
client = boto3.client('redshift-data', region_name='us-east-1')
workgroup = 'default-workgroup'
database = 'dev'

def run_query(sql):
    res = client.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
    qid = res['Id']
    while True:
        desc = client.describe_statement(Id=qid)
        st = desc['Status']
        if st in ['FINISHED', 'FAILED', 'ABORTED']:
            break
        time.sleep(0.5)
    if st != 'FINISHED':
        raise Exception(f"Query failed: {desc.get('Error')}")
    rows = []
    res_data = client.get_statement_result(Id=qid)
    cols = [c['name'] for c in res_data['ColumnMetadata']]
    for rec in res_data['Records']:
        row = [list(c.values())[0] if c else None for c in rec]
        rows.append(dict(zip(cols, row)))
    return rows

print("Current 5 rows in fact_equipment_performance:")
rows = run_query("SELECT * FROM solar_analytics.fact_equipment_performance LIMIT 5;")
for r in rows:
    print(r)

print("\nCount of rows in fact_equipment_performance:")
cnt = run_query("SELECT count(*), count(avg_efficiency_pct), count(distinct anomaly_type) FROM solar_analytics.fact_equipment_performance;")
print(cnt)

print("\nCurrent 5 rows in v_equipment_health:")
rows_v = run_query("SELECT * FROM solar_analytics.v_equipment_health LIMIT 5;")
for r in rows_v:
    print(r)
