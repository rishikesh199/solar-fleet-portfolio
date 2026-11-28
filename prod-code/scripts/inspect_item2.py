import boto3
import json

glue = boto3.client('glue', region_name='us-east-1')
s3 = boto3.client('s3', region_name='us-east-1')
BUCKET = "solar-fleet-data-dev-dce2bda6"

# List all glue jobs starting with solar-fleet- or related
jobs_resp = glue.get_jobs()
jobs = [j for j in jobs_resp['Jobs'] if 'solar' in j['Name']]

print(f"Total matching Glue jobs: {len(jobs)}")

for j in sorted(jobs, key=lambda x: x['Name']):
    name = j['Name']
    script_loc = j['Command'].get('ScriptLocation', 'N/A')
    # Parse S3 bucket and key from script_loc
    if script_loc.startswith("s3://"):
        parts = script_loc[5:].split('/', 1)
        b, k = parts[0], parts[1]
        try:
            head = s3.head_object(Bucket=b, Key=k)
            lm = head['LastModified']
            size = head['ContentLength']
            etag = head['ETag']
            print(f"Job: {name}")
            print(f"  ScriptLocation: {script_loc}")
            print(f"  S3 LastModified: {lm.isoformat()}, Size: {size} bytes, ETag: {etag}")
            # Also check latest run execution for this job
            runs = glue.get_job_runs(JobName=name, MaxResults=1)['JobRuns']
            if runs:
                latest_run = runs[0]
                print(f"  Latest Run ID: {latest_run['Id']}")
                print(f"  Latest Run Status: {latest_run['JobRunState']}")
                print(f"  Started: {latest_run['StartedOn'].isoformat()}, Completed: {latest_run.get('CompletedOn', 'N/A')}")
        except Exception as e:
            print(f"Job: {name} -> Error checking S3: {e}")
    else:
        print(f"Job: {name} -> Invalid script location: {script_loc}")
    print("-" * 60)
