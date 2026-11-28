import boto3
import json

glue = boto3.client('glue', region_name='us-east-1')
jobs = glue.get_jobs()['Jobs']
prod_jobs = [j for j in jobs if '-prod' in j['Name']]
print(f"Total PROD jobs: {len(prod_jobs)}")
for j in sorted(prod_jobs, key=lambda x: x['Name']):
    print(f"\nJob: {j['Name']}")
    print(f"  Script: {j['Command']['ScriptLocation']}")
    print(f"  Role: {j['Role']}")
    print(f"  GlueVersion: {j.get('GlueVersion')}")
    print(f"  NumberOfWorkers: {j.get('NumberOfWorkers')}, WorkerType: {j.get('WorkerType')}")
    print(f"  DefaultArguments: {json.dumps(j.get('DefaultArguments', {}), indent=4)}")
