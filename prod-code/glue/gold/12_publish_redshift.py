"""Publish Gold layer dimensional and fact models to Redshift serving layer."""
import json
import logging
import sys
import uuid
from typing import Any, Dict, List, Optional

try:
    import pyspark.sql.functions as F
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    HAS_PYSPARK = True
except ImportError:
    F = None
    SparkContext = GlueContext = Job = getResolvedOptions = None
    HAS_PYSPARK = False

import boto3
from glue.utils.audit import AuditLogger
from glue.utils.secrets import get_secret

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

TABLES_TO_PUBLISH = [
    ("dimensions/dim_date", "dim_date"),
    ("dimensions/dim_site", "dim_site"),
    ("dimensions/dim_equipment", "dim_equipment"),
    ("dimensions/dim_system", "dim_system"),
    ("dimensions/dim_source", "dim_source"),
    ("dimensions/dim_geography", "dim_geography"),
    ("dimensions/dim_weather_location", "dim_weather_location"),
    ("dimensions/bridge_site_weather_location", "bridge_site_weather_location"),
    ("facts/fact_plant_daily", "fact_plant_daily"),
    ("facts/fact_generation_interval", "fact_generation_interval"),
    ("facts/fact_weather_hourly", "fact_weather_hourly"),
    ("facts/fact_energy_loss", "fact_energy_loss"),
    ("facts/fact_equipment_performance", "fact_equipment_performance"),
    ("facts/fact_eia_state_monthly", "fact_eia_state_monthly"),
    ("facts/fact_utility_rates_monthly", "fact_utility_rates_monthly"),
]


def generate_redshift_manifest(s3_client: Any, bucket: str, table_name: str, file_keys: list, run_id: str) -> str:
    """Generate and upload an immutable run-specific Redshift COPY manifest file for pure Parquet files."""
    entries = []
    for k in file_keys:
        entry = {"url": f"s3://{bucket}/{k}", "mandatory": True}
        try:
            head = s3_client.head_object(Bucket=bucket, Key=k)
            length = head.get("ContentLength") if isinstance(head, dict) else getattr(head, "ContentLength", None)
            if isinstance(length, (int, float)):
                entry["meta"] = {
                    "content_length": int(length),
                    "content_length_in_bytes": int(length)
                }
        except Exception:
            pass
        entries.append(entry)

    manifest_doc = {"entries": entries}
    run_manifest_key = f"gold/published/{table_name}/run_{run_id}/manifest.json"
    latest_manifest_key = f"gold/published/{table_name}/manifest.json"

    body_bytes = json.dumps(manifest_doc, indent=2).encode("utf-8")

    # 1. Write immutable run-specific manifest
    s3_client.put_object(
        Bucket=bucket,
        Key=run_manifest_key,
        Body=body_bytes,
        ContentType="application/json"
    )

    # 2. Write latest pointer manifest for backward compatibility
    s3_client.put_object(
        Bucket=bucket,
        Key=latest_manifest_key,
        Body=body_bytes,
        ContentType="application/json"
    )
    return run_manifest_key


def main():
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for Glue job execution.")

    args = getResolvedOptions(
        sys.argv,
        ['JOB_NAME', 'environment', 'run_date', 'data_lake_bucket']
    )

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    bucket = args['data_lake_bucket']
    environment = args['environment']
    gold_path = f"s3://{bucket}/gold/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Publish Redshift job for {args['run_date']}, run_id: {run_id}")
    s3_client = boto3.client("s3")

    # Parse optional execution_mode, redshift_database, redshift_workgroup, and skip_redshift_load arguments
    default_db = f"solar_fleet_{environment}" if environment == "prod" else "solar_fleet_real_5y"
    redshift_database = default_db
    explicit_workgroup = None
    execution_mode = "standard"
    skip_redshift_load = False
    for i, arg in enumerate(sys.argv):
        if arg in ("--redshift_database", "-redshift_database") and i + 1 < len(sys.argv):
            redshift_database = sys.argv[i + 1].strip()
        if arg in ("--redshift_workgroup", "-redshift_workgroup") and i + 1 < len(sys.argv):
            explicit_workgroup = sys.argv[i + 1].strip()
        if arg in ("--execution_mode", "-execution_mode") and i + 1 < len(sys.argv):
            execution_mode = sys.argv[i + 1].strip()
        if arg in ("--skip_redshift_load", "-skip_redshift_load") and i + 1 < len(sys.argv):
            skip_redshift_load = sys.argv[i + 1].strip().lower() == "true"

    is_canary = execution_mode in ["canary", "canary_test", "smoke_test"]
    if is_canary:
        logger.info(f"RUNNING IN CANARY MODE: Canary outputs isolated to canary_sandbox/{run_id}/, latest/ and Redshift serving tables will not be modified.")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="gold_serving",
        dataset="redshift_published",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        # Resolve Redshift credentials secret & active workgroup safely
        secret_name = f"solar-fleet/redshift-credentials-{environment}"
        creds = None
        secret_arn = None
        try:
            creds = get_secret(secret_name)
            secret_arn = resolve_secret_arn(secret_name)
        except Exception:
            try:
                creds = get_secret("solar-fleet/redshift-credentials")
                secret_arn = resolve_secret_arn("solar-fleet/redshift-credentials")
            except Exception:
                logger.info("Redshift credentials secret not found; will use workgroup IAM authentication if enabled.")

        from glue.utils.redshift_loader import resolve_workgroup_name
        redshift_workgroup = resolve_workgroup_name(
            environment=environment,
            explicit_workgroup=explicit_workgroup,
            secret_creds=creds,
        )

        total_published_rows = 0
        published_counts: Dict[str, int] = {}
        export_failures: List[str] = []

        for delta_subpath, table_name in TABLES_TO_PUBLISH:
            source_table_path = f"{gold_path}{delta_subpath}/"
            if is_canary:
                publish_parquet_path = f"s3://{bucket}/canary_sandbox/{run_id}/gold/published/{table_name}/data/"
                latest_parquet_path = None
            else:
                publish_parquet_path = f"s3://{bucket}/gold/published/{table_name}/run_{run_id}/data/"
                latest_parquet_path = f"s3://{bucket}/gold/published/{table_name}/latest/data/"

            logger.info(f"Publishing {source_table_path} -> {publish_parquet_path}")
            try:
                df = spark.read.format("delta").load(source_table_path)
                row_count = df.count()
                total_published_rows += row_count
                published_counts[table_name] = row_count

                # 1. Export active snapshot to clean Parquet for Redshift COPY (DEF-27, DEF-44)
                df.write.mode("overwrite").parquet(publish_parquet_path)
                if latest_parquet_path:
                    df.write.mode("overwrite").parquet(latest_parquet_path)

                # 2. Generate immutable Redshift COPY manifest
                prefix = f"canary_sandbox/{run_id}/gold/published/{table_name}/data/" if is_canary else f"gold/published/{table_name}/run_{run_id}/data/"
                resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
                parquet_keys = [obj["Key"] for obj in resp.get("Contents", []) if obj["Key"].endswith(".parquet")]
                if parquet_keys:
                    generate_redshift_manifest(s3_client, bucket, table_name, parquet_keys, run_id)

                logger.info(f"Successfully exported {table_name}. Row count: {row_count}")

            except Exception as table_err:
                logger.error(f"Failed to export {table_name}: {table_err}")
                export_failures.append(f"{table_name}: {table_err}")

        if export_failures:
            raise RuntimeError(
                "Gold-to-Parquet publish export failed before Redshift load: " + "; ".join(export_failures)
            )

        # 3. Execute Redshift Data API transactional staging load + bounded polling + validation
        if not is_canary and not skip_redshift_load:
            execute_redshift_load_and_validate(
                bucket=bucket,
                run_id=run_id,
                database=redshift_database,
                workgroup_name=redshift_workgroup,
                secret_arn=secret_arn,
                creds=creds,
                published_row_counts=published_counts,
            )

        audit.update_metrics(records_written=total_published_rows)
        logger.info(f"Redshift publishing completed and validated. Total rows exported: {total_published_rows}")

    job.commit()


def resolve_secret_arn(secret_name: str, sm_client: Any = None) -> str:
    """Resolve full Secrets Manager ARN for Redshift Data API calls."""
    client = sm_client or boto3.client("secretsmanager")
    desc = client.describe_secret(SecretId=secret_name)
    return desc["ARN"]


def _secret_has_real_credentials(creds: Any) -> bool:
    """Return False when Terraform placeholder secret values are still present."""
    if not isinstance(creds, dict):
        return False
    status = str(creds.get("status", ""))
    username = str(creds.get("username", ""))
    if "PLACEHOLDER" in status or "PENDING_PROMOTION" in username:
        return False
    return bool(username)


def execute_redshift_load_and_validate(
    bucket: str,
    run_id: str,
    database: str,
    workgroup_name: str,
    secret_arn: Optional[str] = None,
    creds: Optional[Dict[str, Any]] = None,
    published_row_counts: Optional[Dict[str, int]] = None,
    redshift_client: Any = None,
    max_polls: int = 120,
    poll_interval_seconds: float = 2.0,
    timeout_seconds: float = 300.0,
) -> Dict[str, Any]:
    """Run transactional staging load and serving validation for all published tables.

    Fails closed (raises RedshiftLoadError subclasses) on SQL failures, polling timeouts,
    or validation failures so Step Functions never emits a false success notification.
    """
    from glue.utils.redshift_loader import load_and_validate_published_tables

    client = redshift_client or boto3.client("redshift-data")
    effective_secret = secret_arn if _secret_has_real_credentials(creds) else None

    table_names = [tbl for _, tbl in TABLES_TO_PUBLISH]
    return load_and_validate_published_tables(
        client=client,
        table_names=table_names,
        bucket=bucket,
        run_id=run_id,
        database=database,
        workgroup_name=workgroup_name,
        secret_arn=effective_secret,
        published_row_counts=published_row_counts,
        use_manifest=True,
        max_polls=max_polls,
        poll_interval_seconds=poll_interval_seconds,
        timeout_seconds=timeout_seconds,
    )


if __name__ == "__main__":
    main()
