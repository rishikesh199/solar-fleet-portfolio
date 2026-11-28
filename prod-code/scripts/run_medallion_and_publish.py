"""Run complete Medallion pipeline for NASA weather (Bronze -> Silver -> Gold -> Redshift Publish)."""
import time
import boto3

glue = boto3.client("glue", region_name="us-east-1")
BUCKET = "solar-fleet-data-dev-dce2bda6"
ENV = "dev"


def run_and_wait(job_name: str):
    print(f"\n--- Starting {job_name} ---")
    resp = glue.start_job_run(
        JobName=job_name,
        Arguments={
            "--environment": ENV,
            "--run_date": "latest",
            "--data_lake_bucket": BUCKET,
        }
    )
    run_id = resp["JobRunId"]
    print(f"JobRunId: {run_id}")
    while True:
        status_resp = glue.get_job_run(JobName=job_name, RunId=run_id)
        state = status_resp["JobRun"]["JobRunState"]
        if state in ["SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"]:
            if state != "SUCCEEDED":
                err = status_resp["JobRun"].get("ErrorMessage", "Unknown error")
                raise RuntimeError(f"Job {job_name} failed with state {state}: {err}")
            print(f"SUCCESS: {job_name} completed in {status_resp['JobRun'].get('ExecutionTime', 0)}s")
            break
        print(f"Waiting on {job_name}... state={state}")
        time.sleep(12)


def main():
    print("=== Starting Full Medallion Pipeline Execution ===")
    
    # 1. Bronze NASA POWER
    run_and_wait("solar-fleet-03_bronze_nasa_power-dev")

    # 2. Silver Standardize
    run_and_wait("solar-fleet-05_silver_standardize-dev")

    # 3. Gold Generation
    run_and_wait("solar-fleet-09_gold_generation-dev")

    # 4. Gold Energy Loss
    run_and_wait("solar-fleet-10_gold_energy_loss-dev")

    # 5. Gold Daily Metrics
    run_and_wait("solar-fleet-11_gold_daily_metrics-dev")

    # 6. Redshift Publishing
    run_and_wait("solar-fleet-12_publish_redshift-dev")

    print("\n=== Medallion Pipeline Execution Completed Successfully! ===")


if __name__ == "__main__":
    main()
