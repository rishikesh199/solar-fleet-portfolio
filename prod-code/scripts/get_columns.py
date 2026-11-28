import boto3
import time

client = boto3.client('redshift-data', region_name='us-east-1')
SECRET_ARN = 'arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj'

for t in ['fact_plant_daily', 'fact_generation_interval', 'fact_energy_loss', 'v_equipment_health', 'v_energy_loss_analysis']:
    resp = client.execute_statement(
        WorkgroupName='default-workgroup',
        Database='dev',
        SecretArn=SECRET_ARN,
        Sql=f'SELECT * FROM solar_analytics.{t} LIMIT 1;'
    )
    stmt_id = resp['Id']
    while True:
        st = client.describe_statement(Id=stmt_id)
        if st['Status'] in ('FINISHED', 'FAILED', 'ABORTED'):
            break
        time.sleep(0.5)
    if st['Status'] == 'FINISHED':
        res = client.get_statement_result(Id=stmt_id)
        cols = [c['name'] for c in res['ColumnMetadata']]
        print(f"{t}: {cols}")
    else:
        print(f"{t} ERROR: {st.get('Error')}")
