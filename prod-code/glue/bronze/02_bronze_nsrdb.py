"""Bronze ingestion job for NREL NSRDB solar radiation data."""
import functools
import logging
import re
import sys
import uuid

import boto3

try:
    import pyspark.sql.functions as F
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    F = None
    SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    HAS_PYSPARK = False

from glue.utils.audit import AuditLogger
from glue.utils.locations import FLEET_SITE_REGISTRY

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def clean_column_name(col_name: str) -> str:
    """Standardize column names to lower_snake_case."""
    return col_name.strip().lower().replace(" ", "_").replace("-", "_")


def main():
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for Glue job execution.")

    args = getResolvedOptions(
        sys.argv,
        ['JOB_NAME', 'environment', 'run_date', 'source', 'data_lake_bucket']
    )

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    bucket = args['data_lake_bucket']
    environment = args['environment']

    # Check for execution_mode, run_id, and filter by date / canary prefix
    execution_mode = "standard"
    parsed_run_id = None
    for i, arg in enumerate(sys.argv):
        if arg in ("--execution_mode", "-execution_mode") and i + 1 < len(sys.argv):
            execution_mode = sys.argv[i + 1].strip()
        if arg in ("--run_id", "-run_id") and i + 1 < len(sys.argv):
            parsed_run_id = sys.argv[i + 1].strip()

    is_canary = execution_mode in ["canary", "canary_test", "smoke_test"]
    run_id = parsed_run_id if parsed_run_id else str(uuid.uuid4())
    run_date_val = args.get('run_date', '')
    target_year = str(run_date_val)[:4] if len(str(run_date_val)) >= 4 else None

    if is_canary:
        raw_prefix = f"canary_sandbox/{run_id}/raw/nsrdb/"
        bronze_path = f"s3://{bucket}/canary_sandbox/{run_id}/bronze/nsrdb/"
        audit_table = None  # Strictly avoid production DynamoDB writes during canary
        delta_audit_path = f"s3://{bucket}/canary_sandbox/{run_id}/audit/"
        logger.info(f"CANARY MODE: Reading from {raw_prefix} -> {bronze_path} (DynamoDB audit suppressed)")
    else:
        raw_prefix = f"raw/nsrdb/year={target_year}/" if target_year else "raw/nsrdb/"
        bronze_path = f"s3://{bucket}/bronze/nsrdb/"
        audit_table = f"solar-fleet-audit-log-{environment}"
        delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    logger.info(f"Starting Bronze NSRDB ingestion for run_date: {args['run_date']}, run_id: {run_id}, raw_prefix: {raw_prefix}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="nsrdb",
        dataset="solar_weather",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        # Discover all site CSVs directly using S3 API to avoid partition schema collisions
        s3_client = boto3.client("s3")
        paginator = s3_client.get_paginator("list_objects_v2")
        csv_keys = []
        for page in paginator.paginate(Bucket=bucket, Prefix=raw_prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.endswith(".csv"):
                    csv_keys.append(key)

        logger.info(f"Discovered {len(csv_keys)} raw NSRDB CSV files in s3://{bucket}/{raw_prefix}")

        site_dfs = []
        for key in csv_keys:
            m_site = re.search(r"site_id=([^/]+)", key)
            site_id = m_site.group(1) if m_site else "unknown"
            s3_file_url = f"s3://{bucket}/{key}"
            logger.info(f"Reading NSRDB site_id={site_id} from {s3_file_url}")

            sdf = spark.read.option("header", "true").option("inferSchema", "true").csv(s3_file_url)
            for c in sdf.columns:
                cleaned = clean_column_name(c)
                if cleaned != c:
                    sdf = sdf.withColumnRenamed(c, cleaned)

            sdf = sdf.withColumn("site_id", F.lit(site_id))
            site_dfs.append(sdf)

        if site_dfs:
            df = functools.reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), site_dfs)
            input_count = df.count()
        else:
            logger.warning("No NSRDB files discovered.")
            input_count = 0

        logger.info(f"Read {input_count} NSRDB records across {len(site_dfs)} sites")
        audit.update_metrics(records_read=input_count)

        if input_count == 0:
            logger.warning("No NSRDB records found.")
            job.commit()
            return

        # Canonical coordinate resolution from FLEET_SITE_REGISTRY
        # Never hardcode Golden CO or default unknown sites to Maui!
        lat_expr = F.lit(None).cast("double")
        lon_expr = F.lit(None).cast("double")
        for sid, site_info in FLEET_SITE_REGISTRY.items():
            lat_expr = F.when(F.col("site_id") == str(sid), F.lit(float(site_info["latitude"]))).otherwise(lat_expr)
            lon_expr = F.when(F.col("site_id") == str(sid), F.lit(float(site_info["longitude"]))).otherwise(lon_expr)

        if "latitude" in df.columns:
            df = df.withColumn("latitude", F.coalesce(F.col("latitude").cast("double"), lat_expr))
        else:
            df = df.withColumn("latitude", lat_expr)

        if "longitude" in df.columns:
            df = df.withColumn("longitude", F.coalesce(F.col("longitude").cast("double"), lon_expr))
        else:
            df = df.withColumn("longitude", lon_expr)

        df_ts = df.withColumn(
            "raw_timestamp",
            F.concat(
                F.lpad(F.col("year").cast("string"), 4, "0"),
                F.lit("-"),
                F.lpad(F.col("month").cast("string"), 2, "0"),
                F.lit("-"),
                F.lpad(F.col("day").cast("string"), 2, "0"),
                F.lit("T"),
                F.lpad(F.col("hour").cast("string"), 2, "0"),
                F.lit(":"),
                F.lpad(F.coalesce(F.col("minute"), F.lit(0)).cast("string"), 2, "0"),
                F.lit(":00Z")
            )
        )

        df_meta = df_ts \
            .withColumn("_ingest_timestamp", F.current_timestamp()) \
            .withColumn("_ingestion_run_id", F.lit(run_id)) \
            .withColumn("_source_system", F.lit("nsrdb")) \
            .withColumn("_record_hash", F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("site_id").cast("string"), F.lit("")),
                    F.coalesce(F.col("latitude").cast("string"), F.lit("")),
                    F.coalesce(F.col("longitude").cast("string"), F.lit("")),
                    F.coalesce(F.col("raw_timestamp"), F.lit("")),
                    F.coalesce(F.col("ghi").cast("string") if "ghi" in df.columns else F.lit(""), F.lit("")),
                    F.coalesce(F.col("dni").cast("string") if "dni" in df.columns else F.lit(""), F.lit("")),
                    F.coalesce(F.col("dhi").cast("string") if "dhi" in df.columns else F.lit(""), F.lit(""))
                ),
                256
            ))

        df_final = df_meta.withColumn("year", F.col("year").cast("integer"))

        logger.info(f"Writing Bronze NSRDB to Delta: {bronze_path}")
        df_final.write \
            .format("delta") \
            .partitionBy("year", "site_id") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save(bronze_path)

        output_count = df_final.count()
        audit.update_metrics(records_written=output_count)
        logger.info(f"Bronze NSRDB ingestion complete. Written: {output_count}")

    job.commit()


if __name__ == "__main__":
    main()
