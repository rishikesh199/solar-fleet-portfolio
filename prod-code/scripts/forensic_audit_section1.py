import boto3
import json

glue = boto3.client('glue', region_name='us-east-1')
runs_05 = glue.get_job_runs(JobName='solar-fleet-05_silver_standardize-dev', MaxResults=5)['JobRuns']
runs_09 = glue.get_job_runs(JobName='solar-fleet-09_gold_generation-dev', MaxResults=5)['JobRuns']

print('=== 05_silver_standardize-dev JobRuns ===')
for r in runs_05:
    print(f"Id: {r['Id']}, State: {r['JobRunState']}, Started: {r['StartedOn']}, Completed: {r.get('CompletedOn')}, Args: {r.get('Arguments')}, Error: {r.get('ErrorMessage')}")

print('\n=== 09_gold_generation-dev JobRuns ===')
for r in runs_09:
    print(f"Id: {r['Id']}, State: {r['JobRunState']}, Started: {r['StartedOn']}, Completed: {r.get('CompletedOn')}, Args: {r.get('Arguments')}, Error: {r.get('ErrorMessage')}")

job_05 = glue.get_job(JobName='solar-fleet-05_silver_standardize-dev')['Job']
job_09 = glue.get_job(JobName='solar-fleet-09_gold_generation-dev')['Job']
print('\n=== Job Configurations ===')
print('05 ScriptLocation:', job_05['Command']['ScriptLocation'])
print('05 ExtraPyFiles:', job_05.get('DefaultArguments', {}).get('--extra-py-files'))
print('09 ScriptLocation:', job_09['Command']['ScriptLocation'])
print('09 ExtraPyFiles:', job_09.get('DefaultArguments', {}).get('--extra-py-files'))
