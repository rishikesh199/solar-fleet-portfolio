"""Dedicated Weekly Delta Lake Maintenance Glue Job (PROD).

Performs compaction (OPTIMIZE) and safe VACUUM (retaining >= 168 hours)
across an explicit allowlist of production Delta Lake tables.
Includes concurrency overlap prevention and comprehensive audit logging.
"""
import logging
import sys
import uuid
from typing import List, Dict, Any

try:
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    HAS_PYSPARK = False

import boto3
from glue.utils.audit import AuditLogger

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Explicit allowlist of intended PROD Delta tables
DELTA_TABLE_ALLOWLIST: List[str] = [
    "bronze/pvdaq",
    "bronze/nasa_power",
    "bronze/eia",
    "bronze/eia_retail_sales",
    "bronze/nsrdb",
    "silver/standardized",
    "silver/deduplicated",
    "silver/enriched",
    "silver/eia_generation",
    "silver/eia_retail_rates",
    "silver/pv_measurements",
    "silver/nasa_power_hourly",
    "gold/dimensions/dim_date",
    "gold/dimensions/dim_site",
    "gold/dimensions/dim_system",
    "gold/dimensions/dim_equipment",
    "gold/dimensions/dim_source",
    "gold/dimensions/dim_geography",
    "gold/dimensions/dim_weather_location",
    "gold/dimensions/bridge_site_weather_location",
    "gold/facts/fact_generation_interval",
    "gold/facts/fact_weather_hourly",
    "gold/facts/fact_plant_daily",
    "gold/facts/fact_energy_loss",
    "gold/facts/fact_equipment_performance",
    "gold/facts/fact_eia_state_monthly",
    "gold/facts/fact_utility_rates_monthly",
    "audit/pipeline_runs"
]

SAFE_VACUUM_HOURS: float = 168.0  # Strict 7-day retention safety floor


def check_pipeline_concurrency(environment: str) -> bool:
    """Check if daily or annual pipelines are currently running to prevent write overlaps."""
    sfn = boto3.client("stepfunctions", region_name="us-east-1")
    state_machines = [
        f"solar-fleet-pipeline-{environment}",
        f"solar-fleet-nsrdb-annual-{environment}"
    ]
    for sm_name in state_machines:
        try:
            sm_arn = f"arn:aws:states:us-east-1:458563125213:stateMachine:{sm_name}"
            runs = sfn.list_executions(stateMachineArn=sm_arn, statusFilter="RUNNING", maxResults=5).get("executions", [])
            if runs:
                logger.warning(f"Active execution detected on {sm_name} (execution: {runs[0]['name']}). Concurrency lock engaged.")
                return False
        except Exception as e:
            logger.info(f"Concurrency check note for {sm_name}: {e}")
    return True


def main():
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for Glue job execution.")

    args = getResolvedOptions(
        sys.argv,
        ['JOB_NAME', 'environment', 'data_lake_bucket']
    )

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    bucket = args['data_lake_bucket']
    environment = args['environment']
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = f"maint-{uuid.uuid4().hex[:12]}"
    logger.info(f"Starting Weekly Delta Maintenance Job: run_id={run_id}, bucket={bucket}")

    # 1. Overlap Prevention Gate
    if not check_pipeline_concurrency(environment):
        logger.warning("Pipeline is currently active. Safely skipping maintenance to avoid write conflicts.")
        job.commit()
        return

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="delta_lake",
        dataset="maintenance",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        tables_compacted = 0
        tables_vacuumed = 0

        # Strict safety assertion: retention check must remain enabled
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")

        for table_rel_path in DELTA_TABLE_ALLOWLIST:
            full_table_path = f"s3://{bucket}/{table_rel_path}"
            try:
                if DeltaTable.isDeltaTable(spark, full_table_path):
                    logger.info(f"Processing Delta maintenance on: {full_table_path}")
                    dt = DeltaTable.forPath(spark, full_table_path)

                    # 1. Compaction / OPTIMIZE
                    try:
                        dt.optimize().executeCompaction()
                        tables_compacted += 1
                        logger.info(f"OPTIMIZE compaction successful for: {table_rel_path}")
                    except Exception as opt_err:
                        logger.info(f"OPTIMIZE not available or skipped for {table_rel_path}: {opt_err}")

                    # 2. Safe VACUUM (>= 168 hours)
                    dt.vacuum(SAFE_VACUUM_HOURS)
                    tables_vacuumed += 1
                    logger.info(f"Safe VACUUM (retain {SAFE_VACUUM_HOURS}h) successful for: {table_rel_path}")
                else:
                    logger.info(f"Skipping non-existent Delta table: {table_rel_path}")
            except Exception as tbl_err:
                logger.warning(f"Error during maintenance on {table_rel_path}: {tbl_err}")

        audit.update_metrics(records_written=tables_vacuumed)
        logger.info(
            f"Maintenance complete. Tables compacted: {tables_compacted}, "
            f"Tables vacuumed: {tables_vacuumed} (Safe retention: {SAFE_VACUUM_HOURS} hours)."
        )

    job.commit()


if __name__ == "__main__":
    main()
