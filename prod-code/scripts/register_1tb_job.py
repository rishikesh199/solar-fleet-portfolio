import boto3

glue = boto3.client('glue', region_name='us-east-1')
bucket = 'solar-fleet-data-dev-dce2bda6'
job_name = 'solar-fleet-benchmark-stage3-1tb-dev'
role_arn = 'arn:aws:iam::458563125213:role/solar-fleet-glue-execution-dev'
script_location = f's3://{bucket}/scripts/glue/benchmarks/benchmark_stage3_1tb.py'

default_arguments = {
    '--job-language': 'python',
    '--enable-metrics': 'true',
    '--enable-continuous-cloudwatch-log': 'true',
    '--enable-spark-ui': 'true',
    '--spark-event-logs-path': f's3://{bucket}/spark-logs/',
    '--datalake-formats': 'delta',
    '--conf': 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --conf spark.sql.shuffle.partitions=3200 --conf spark.sql.adaptive.enabled=true --conf spark.sql.adaptive.coalescePartitions.enabled=true --conf spark.sql.adaptive.skewJoin.enabled=true',
    '--benchmark_run_id': 'stage3_1tb_template',
    '--data_lake_bucket': bucket,
    '--environment': 'dev',
}

job_params = {
    'Name': job_name,
    'Role': role_arn,
    'ExecutionProperty': {'MaxConcurrentRuns': 1},
    'Command': {
        'Name': 'glueetl',
        'ScriptLocation': script_location,
        'PythonVersion': '3'
    },
    'DefaultArguments': default_arguments,
    'MaxRetries': 0,
    'Timeout': 120,
    'GlueVersion': '4.0',
    'WorkerType': 'G.2X',
    'NumberOfWorkers': 50,
}

try:
    glue.get_job(JobName=job_name)
    print(f"Job {job_name} already exists. Updating definition...")
    glue.update_job(JobName=job_name, JobUpdate=job_params)
    print(f"Job {job_name} updated successfully.")
except glue.exceptions.EntityNotFoundException:
    print(f"Job {job_name} does not exist. Creating new job definition...")
    glue.create_job(**job_params)
    print(f"Job {job_name} created successfully.")

j = glue.get_job(JobName=job_name)['Job']
print(f"Verified Job: {j['Name']}")
print(f"  WorkerType:      {j.get('WorkerType')}")
print(f"  NumberOfWorkers: {j.get('NumberOfWorkers')}")
print(f"  Allocated DPUs:  {j.get('NumberOfWorkers') * 2} DPUs")
print(f"  GlueVersion:     {j.get('GlueVersion')}")
print(f"  ScriptLocation:  {j['Command']['ScriptLocation']}")
print(f"  Timeout:         {j.get('Timeout')} minutes")
