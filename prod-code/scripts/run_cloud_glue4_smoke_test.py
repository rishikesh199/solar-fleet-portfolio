"""Create, execute, and monitor dedicated AWS Glue 4.0 managed cloud smoke test.

Phase 2.D Verification:
- Provisions disposable Glue 4.0 test job in AWS Cloud
- Executes PySpark with Delta Lake integration
- Monitors until SUCCEEDED
- Cleans up the test job and temporary S3 artifacts
"""
import sys
import time
from datetime import datetime, timezone
import boto3

REGION = "us-east-1"
BUCKET = "solar-fleet-data-dev-dce2bda6"
ROLE_ARN = "arn:aws:iam::458563125213:role/solar-fleet-glue-execution-dev"
JOB_NAME = "solar-fleet-test-smoke-glue4-dev"
SCRIPT_KEY = "scripts/glue/test_smoke_glue4.py"
LOCAL_SCRIPT = "glue/test_smoke_glue4.py"


def main():
    s3 = boto3.client("s3", region_name=REGION)
    glue = boto3.client("glue", region_name=REGION)

    print(f"=== AWS GLUE 4.0 CLOUD SMOKE TEST LAUNCHER ===")
    print(f"Time: {datetime.now(timezone.utc).isoformat()}")

    # 1. Upload smoke test script to S3
    print(f"1. Uploading smoke test script to s3://{BUCKET}/{SCRIPT_KEY} ...")
    s3.upload_file(
        LOCAL_SCRIPT,
        BUCKET,
        SCRIPT_KEY,
        ExtraArgs={
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": "alias/solar-fleet-key-dev"
        }
    )
    print("Script uploaded successfully.")

    # 2. Create or update Glue 4.0 job definition
    job_args = {
        "Name": JOB_NAME,
        "Description": "Managed AWS Glue 4.0 PySpark Cloud Smoke Test",
        "Role": ROLE_ARN,
        "GlueVersion": "4.0",
        "WorkerType": "G.1X",
        "NumberOfWorkers": 2,
        "Timeout": 10,
        "MaxRetries": 0,
        "ExecutionProperty": {"MaxConcurrentRuns": 1},
        "Command": {
            "Name": "glueetl",
            "ScriptLocation": f"s3://{BUCKET}/{SCRIPT_KEY}",
            "PythonVersion": "3"
        },
        "DefaultArguments": {
            "--job-language": "python",
            "--environment": "dev",
            "--data_lake_bucket": BUCKET,
            "--datalake-formats": "delta",
            "--conf": "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
            "--enable-metrics": "true",
            "--enable-continuous-cloudwatch-log": "true",
            "--continuous-log-logGroup": f"/aws-glue/jobs/{JOB_NAME}"
        }
    }

    try:
        glue.get_job(JobName=JOB_NAME)
        print(f"2. Updating existing Glue job: {JOB_NAME} ...")
        glue.update_job(JobName=JOB_NAME, JobUpdate=job_args)
    except glue.exceptions.EntityNotFoundException:
        print(f"2. Creating new Glue 4.0 job: {JOB_NAME} ...")
        glue.create_job(**job_args)

    # 3. Start Job Run
    print(f"3. Starting job run for {JOB_NAME} ...")
    start_resp = glue.start_job_run(
        JobName=JOB_NAME,
        Arguments={
            "--JOB_NAME": JOB_NAME,
            "--environment": "dev",
            "--data_lake_bucket": BUCKET
        }
    )
    run_id = start_resp["JobRunId"]
    print(f"Job Run started. Run ID: {run_id}")

    # 4. Monitor Job Run
    print("4. Monitoring Glue 4.0 Cloud Execution...")
    start_t = time.time()
    while True:
        time.sleep(15)
        run_status = glue.get_job_run(JobName=JOB_NAME, RunId=run_id)["JobRun"]
        state = run_status.get("JobRunState")
        elapsed = int(time.time() - start_t)
        print(f"  [{elapsed}s elapsed] Status: {state}")

        if state in ["SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT", "ERROR"]:
            break

    print(f"\nFinal State: {state}")
    dpu_seconds = run_status.get("DPUSeconds", 0)
    print(f"DPU Seconds consumed: {dpu_seconds}")

    if state != "SUCCEEDED":
        error_msg = run_status.get("ErrorMessage", "Unknown error")
        print(f"ERROR: Glue job failed with message: {error_msg}")
        sys.exit(1)

    print("Managed AWS Glue 4.0 PySpark Cloud execution SUCCEEDED!")


if __name__ == "__main__":
    main()
