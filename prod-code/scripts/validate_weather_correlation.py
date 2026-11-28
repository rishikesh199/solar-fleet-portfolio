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
    if desc.get('HasResultSet'):
        res_data = client.get_statement_result(Id=qid)
        cols = [c['name'] for c in res_data['ColumnMetadata']]
        for rec in res_data['Records']:
            row = [list(c.values())[0] if c else None for c in rec]
            rows.append(dict(zip(cols, row)))
    return qid, rows

print("Querying v_weather_generation_correlation...")
qid, rows = run_query("SELECT * FROM solar_analytics.v_weather_generation_correlation ORDER BY calendar_date LIMIT 10;")
print(f"Statement ID: {qid}")
print(f"Sample 5 rows:")
for r in rows[:5]:
    print(r)

qid_cnt, count_rows = run_query("""
SELECT 
    COUNT(*) as total_rows,
    COUNT(DISTINCT site_id || '_' || calendar_date) as distinct_grain_keys,
    COUNT(DISTINCT site_id) as site_count,
    COUNT(avg_ghi_w_m2) as rows_with_weather_ghi
FROM solar_analytics.v_weather_generation_correlation;
""")
print(f"\nAggregates in v_weather_generation_correlation: {count_rows[0]}")
