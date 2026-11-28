import boto3
import time
import json

client = boto3.client('redshift-data', region_name='us-east-1')
res = client.execute_statement(
    WorkgroupName='default-workgroup',
    Database='solar_fleet_prod',
    SecretArn='arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj',
    Sql="SELECT table_type, table_name FROM information_schema.tables WHERE table_schema = 'solar_analytics' ORDER BY table_type, table_name;"
)
stmt_id = res['Id']
while True:
    st = client.describe_statement(Id=stmt_id)
    if st['Status'] in ['FINISHED', 'FAILED', 'ABORTED']:
        if st['Status'] == 'FINISHED':
            recs = client.get_statement_result(Id=stmt_id)['Records']
            print(f"Total objects in solar_fleet_prod.solar_analytics: {len(recs)}")
            for r in recs:
                print(f"  {r[0]['stringValue']:<12} : {r[1]['stringValue']}")
        else:
            print('Error:', st.get('Error'))
        break
    time.sleep(1)
