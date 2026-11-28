import boto3
import time

sm = boto3.client('secretsmanager', region_name='us-east-1')
sec_list = sm.list_secrets(Filters=[{'Key': 'name', 'Values': ['solar-fleet/redshift-credentials']}])
secret_arn = sec_list['SecretList'][0]['ARN']
client = boto3.client('redshift-data', region_name='us-east-1')
workgroup = 'default-workgroup'
database = 'dev'

with open('sql/redshift/create_views.sql', 'r') as f:
    sql = f.read()

# Execute view DDL in Redshift
print("Applying updated views to Redshift...")
res = client.execute_statement(WorkgroupName=workgroup, Database=database, SecretArn=secret_arn, Sql=sql)
qid = res['Id']

while True:
    desc = client.describe_statement(Id=qid)
    st = desc['Status']
    if st in ['FINISHED', 'FAILED', 'ABORTED']:
        break
    time.sleep(0.5)

print(f"Views deployment status: {st}")
if st != 'FINISHED':
    print("Error:", desc.get('Error'))
else:
    print("Successfully updated all views in Redshift!")
