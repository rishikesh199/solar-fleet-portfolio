"""Silver deduplication job using business keys and window ranking."""
import logging
import sys
import uuid

try:
    import pyspark.sql.functions as F
    from pyspark.sql.window import Window
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    F = None
    Window = SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    HAS_PYSPARK = False

from glue.utils.audit import AuditLogger

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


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
    silver_std_path = f"s3://{bucket}/silver/standardized/"
    silver_dedup_path = f"s3://{bucket}/silver/deduplicated/"
    quarantine_path = f"s3://{bucket}/quarantine/duplicates/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Silver Deduplication for {args['run_date']}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="all",
        dataset="silver_deduplicated",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        try:
            df = spark.read.format("delta").load(silver_std_path)
        except Exception as e:
            logger.warning(f"Standardized path empty or missing: {e}")
            job.commit()
            return

        total_records = df.count()
        audit.update_metrics(records_read=total_records)

        # Build business key per source:
        # PVDAQ: site_id + equipment_id + event_timestamp_utc
        # NSRDB: latitude + longitude + event_timestamp_utc
        # NASA: latitude + longitude + event_timestamp_utc
        # EIA: state + period
        order_col = F.col("_ingest_timestamp") if "_ingest_timestamp" in df.columns else F.col("event_timestamp_utc")

        df_keys = df.withColumn(
            "business_key",
            F.when(
                F.col("source_system") == "pvdaq",
                F.concat_ws("||", F.coalesce(F.col("site_id"), F.lit("")), F.coalesce(F.col("equipment_id"), F.lit("")), F.col("event_timestamp_utc").cast("string"))
            ).otherwise(
                F.concat_ws("||", F.col("source_system"), F.coalesce(F.col("site_id"), F.lit("")), F.col("event_timestamp_utc").cast("string"))
            )
        )

        windowSpec = Window.partitionBy("business_key").orderBy(order_col.desc())
        df_ranked = df_keys.withColumn("rn", F.row_number().over(windowSpec))

        df_dedup = df_ranked.filter(F.col("rn") == 1).drop("rn", "business_key")
        df_dups = df_ranked.filter(F.col("rn") > 1).drop("rn", "business_key") \
            .withColumn("quarantine_reason", F.lit("DUPLICATE_BUSINESS_KEY")) \
            .withColumn("quarantine_timestamp", F.current_timestamp())

        dups_count = df_dups.count()
        dedup_count = df_dedup.count()

        logger.info(f"Deduplication complete. Total: {total_records}, Kept: {dedup_count}, Quarantined: {dups_count}")
        audit.update_metrics(records_written=dedup_count, records_quarantined=dups_count)

        # Quarantine duplicates
        if dups_count > 0:
            df_dups.write.format("delta").mode("append").option("mergeSchema", "true").save(quarantine_path)

        # Write clean deduplicated records using Delta MERGE for idempotency
        if DeltaTable.isDeltaTable(spark, silver_dedup_path):
            delta_target = DeltaTable.forPath(spark, silver_dedup_path)
            delta_target.alias("target").merge(
                df_dedup.alias("source"),
                "target.source_system = source.source_system AND "
                "coalesce(target.site_id, '') = coalesce(source.site_id, '') AND "
                "coalesce(target.equipment_id, '') = coalesce(source.equipment_id, '') AND "
                "target.event_timestamp_utc = source.event_timestamp_utc"
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            df_dedup.write.format("delta").mode("append").option("mergeSchema", "true").save(silver_dedup_path)

    job.commit()


if __name__ == "__main__":
    main()
