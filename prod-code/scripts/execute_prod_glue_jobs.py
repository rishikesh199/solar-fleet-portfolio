"""Execute and monitor AWS Glue 4.0 jobs for PROD Medallion pipeline."""
import sys
import time
import json
import logging
from typing import Dict, Any, List
import boto3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("glue_executor")

BUCKET = "solar-fleet-data-prod-213d3bb7"
ENV = "prod"
REGION = "us-east-1"

glue = boto3.client("glue", region_name=REGION)


def run_and_monitor(job_name: str, arguments: Dict[str, str] = None) -> Dict[str, Any]:
    """Start Glue job run and monitor until completion."""
    args = {
        "--environment": ENV,
        "--run_date": "latest",
        "--data_lake_bucket": BUCKET,
    }
    if arguments:
        args.update(arguments)

    logger.info(f"Triggering {job_name} with arguments: {args}")
    resp = glue.start_job_run(
        JobName=job_name,
        Arguments=args
    )
    run_id = resp["JobRunId"]
    logger.info(f"Started {job_name} | JobRunId: {run_id}")

    start_time = time.time()
    while True:
        status_resp = glue.get_job_run(JobName=job_name, RunId=run_id)
        job_run = status_resp["JobRun"]
        state = job_run["JobRunState"]
        exec_time = job_run.get("ExecutionTime", int(time.time() - start_time))
        dpu_seconds = job_run.get("DPUSeconds", None)

        if state in ("SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"):
            if state != "SUCCEEDED":
                error_msg = job_run.get("ErrorMessage", "Unknown error")
                logger.error(f"FAILED: {job_name} (RunId: {run_id}) | State: {state} | Error: {error_msg}")
                return {
                    "job_name": job_name,
                    "run_id": run_id,
                    "state": state,
                    "execution_time_seconds": exec_time,
                    "dpu_seconds": dpu_seconds,
                    "error_message": error_msg,
                    "success": False
                }
            logger.info(f"SUCCESS: {job_name} (RunId: {run_id}) | Duration: {exec_time}s | DPUSeconds: {dpu_seconds}")
            return {
                "job_name": job_name,
                "run_id": run_id,
                "state": state,
                "execution_time_seconds": exec_time,
                "dpu_seconds": dpu_seconds,
                "success": True
            }

        logger.info(f"Waiting on {job_name}... State: {state} (Elapsed: {int(time.time() - start_time)}s)")
        time.sleep(15)


def run_pipeline(jobs_to_run: List[str] = None):
    pipeline_jobs = jobs_to_run or [
        "solar-fleet-01_bronze_pvdaq-prod",
        "solar-fleet-03_bronze_nasa_power-prod",
        "solar-fleet-05_silver_standardize-prod",
        "solar-fleet-06_silver_deduplicate-prod",
        "solar-fleet-07_silver_enrich-prod",
        "solar-fleet-08_gold_dimensions-prod",
        "solar-fleet-09_gold_generation-prod",
        "solar-fleet-10_gold_energy_loss-prod",
        "solar-fleet-11_gold_daily_metrics-prod",
        "solar-fleet-12_publish_redshift-prod",
    ]

    results = []
    logger.info(f"=== Starting Execution of {len(pipeline_jobs)} PROD Glue Jobs ===")
    
    for job in pipeline_jobs:
        res = run_and_monitor(job)
        results.append(res)
        if not res["success"]:
            logger.error(f"Pipeline halted due to failure in {job}")
            break

    output_path = "scripts/prod_glue_execution_results.json"
    with open(output_path, "w") as f:
        json.dump(results, f, indent=2)
    logger.info(f"Saved run execution metrics to {output_path}")

    return results


if __name__ == "__main__":
    jobs = sys.argv[1:] if len(sys.argv) > 1 else None
    run_pipeline(jobs)
