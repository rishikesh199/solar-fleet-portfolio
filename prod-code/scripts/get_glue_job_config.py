import boto3
import json

glue = boto3.client('glue', region_name='us-east-1')

job_name = 'solar-fleet-benchmark-stage3-1tb-dev'
try:
    resp = glue.get_job(JobName=job_name)
    job = resp['Job']
    print("=== AWS Glue Job Definition: " + job_name + " ===")
    print("Name:              ", job.get('Name'))
    print("Role:              ", job.get('Role'))
    print("GlueVersion:       ", job.get('GlueVersion'))
    print("WorkerType:        ", job.get('WorkerType'))
    print("NumberOfWorkers:   ", job.get('NumberOfWorkers'))
    print("Allocated DPUs:    ", job.get('NumberOfWorkers', 0) * (2 if job.get('WorkerType') == 'G.2X' else 1))
    print("Timeout (min):     ", job.get('Timeout'))
    print("MaxRetries:        ", job.get('MaxRetries'))
    print("ScriptLocation:    ", job.get('Command', {}).get('ScriptLocation'))
    print("DefaultArguments:  ")
    for k, v in sorted(job.get('DefaultArguments', {}).items()):
        print(f"  {k}: {v}")
except Exception as e:
    print(f"Error fetching job {job_name}: {e}")
