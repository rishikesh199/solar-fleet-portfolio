import boto3

glue = boto3.client('glue', region_name='us-east-1')

# Test worker types by calling update_job or testing validation
candidate_worker_types = [
    'Standard', 'G.1X', 'G.2X', 'G.4X', 'G.8X', 'G.12X', 'G.16X',
    'R.1X', 'R.2X', 'R.4X', 'R.8X', 'Z.2X'
]

print("Testing Glue worker type support in us-east-1 for Glue 4.0:")
for wt in candidate_worker_types:
    try:
        # Dry run via updating a test job or creating dummy
        # We can check with a dummy job create that is immediately deleted or caught by validation
        resp = glue.create_job(
            Name='solar-fleet-test-worker-type-check',
            Role='arn:aws:iam::458563125213:role/solar-fleet-glue-execution-dev',
            Command={'Name': 'glueetl', 'ScriptLocation': 's3://solar-fleet-data-dev-dce2bda6/scripts/test.py'},
            GlueVersion='4.0',
            WorkerType=wt,
            NumberOfWorkers=2
        )
        print(f"  WorkerType '{wt}': SUPPORTED")
        glue.delete_job(JobName='solar-fleet-test-worker-type-check')
    except Exception as e:
        err = str(e)
        if 'Value \'' + wt + '\' at \'workerType\' failed to satisfy constraint' in err or 'Member must satisfy enum value set' in err:
            print(f"  WorkerType '{wt}': NOT SUPPORTED by enum constraint ({err.split(':')[-1].strip()})")
        else:
            print(f"  WorkerType '{wt}': Result: {err.split(':')[-1].strip()}")
