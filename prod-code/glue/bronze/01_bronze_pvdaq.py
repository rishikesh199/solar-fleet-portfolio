"""Bronze ingestion job for NREL PVDAQ solar telemetry."""
import logging
import sys
import uuid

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

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def transform_pvdaq_to_bronze(df, run_id: str = "test-run"):
    """
    Transform raw PVDAQ DataFrame into Bronze schema.
    Supports both:
    1. OpenEDI EAV format (system_id, measured_on, metric_id, value)
    2. Wide telemetry format (system_id, raw_timestamp, ac_power, ...)
    """
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for transform_pvdaq_to_bronze.")
    cols_lower = [c.lower() for c in df.columns]
    cols_map = {c.lower(): c for c in df.columns}

    # 1. Detect and adapt OpenEDI EAV format
    if "metric_id" in cols_lower and "value" in cols_lower:
        sys_col = cols_map.get("system_id", cols_map.get("site_id", "system_id"))
        ts_col = cols_map.get("measured_on", cols_map.get("timestamp", cols_map.get("date_time", "measured_on")))
        metric_col = cols_map.get("metric_id", "metric_id")
        val_col = cols_map.get("value", "value")

        df_work = df.groupBy(sys_col, ts_col).pivot(metric_col).agg(F.first(val_col))
        work_cols = {c.lower(): c for c in df_work.columns}
        sys_target = work_cols.get(sys_col.lower(), sys_col)
        ts_target = work_cols.get(ts_col.lower(), ts_col)
    else:
        df_work = df
        work_cols = {c.lower(): c for c in df_work.columns}
        sys_target = work_cols.get("system_id", work_cols.get("site_id", work_cols.get("siteid", "system_id")))
        ts_target = work_cols.get("measured_on", work_cols.get("timestamp", work_cols.get("raw_timestamp", work_cols.get("date-time", "timestamp"))))

    def find_col(keywords, default=None, exclude=None):
        for kw in keywords:
            for k in work_cols:
                if kw in k:
                    if exclude and any(ex in k for ex in exclude):
                        continue
                    return work_cols[k]
        return default

    # Metric column matching
    ac_col = find_col(["ac_power", "raw_ac_power", "power_ac", "kwatts", "ac_output"], exclude=["kwh"])
    dc_col = find_col(["dc_power", "raw_dc_power", "power_dc", "dc_output", "dc_voltage"])
    energy_col = find_col(["kwh", "energy_kwh", "raw_energy", "energy"])
    ambient_col = find_col(["ambient_temp", "temp_ambient", "air_temp"])
    module_col = find_col(["module_temp", "temp_module", "cell_temp", "temperature"])
    irr_col = find_col(["poa_irradiance", "irradiance", "irr_poa", "ghi", "dni"])

    eq_target = work_cols.get("equipment_id", None)

    df_mapped = df_work \
        .withColumn("system_id", F.col(sys_target).cast("string") if sys_target in df_work.columns else F.lit("2105")) \
        .withColumn("equipment_id", F.col(eq_target).cast("string") if eq_target and eq_target in df_work.columns else F.lit("2105_telemetry")) \
        .withColumn("raw_timestamp", F.col(ts_target).cast("string") if ts_target in df_work.columns else F.current_timestamp().cast("string")) \
        .withColumn("raw_ac_power", F.col(ac_col).cast("double") if ac_col and ac_col in df_work.columns else F.lit(None).cast("double")) \
        .withColumn("raw_dc_power", F.col(dc_col).cast("double") if dc_col and dc_col in df_work.columns else F.lit(None).cast("double")) \
        .withColumn("raw_energy", F.col(energy_col).cast("double") if energy_col and energy_col in df_work.columns else F.lit(None).cast("double")) \
        .withColumn("ambient_temp", F.col(ambient_col).cast("double") if ambient_col and ambient_col in df_work.columns else F.lit(None).cast("double")) \
        .withColumn("module_temp", F.col(module_col).cast("double") if module_col and module_col in df_work.columns else F.lit(None).cast("double")) \
        .withColumn("irradiance", F.col(irr_col).cast("double") if irr_col and irr_col in df_work.columns else F.lit(None).cast("double")) \
        .withColumn("is_synthetic", F.lit(False)) \
        .withColumn("_ingest_timestamp", F.current_timestamp()) \
        .withColumn("_ingestion_run_id", F.lit(run_id)) \
        .withColumn("_source_system", F.lit("pvdaq")) \
        .withColumn("_file_name", F.lit("pvdaq_batch") if "_file_name" not in df_work.columns else F.col("_file_name")) \
        .withColumn("_schema_version", F.lit("1.1"))

    hash_exprs = [
        F.coalesce(F.col("system_id").cast("string"), F.lit("")),
        F.coalesce(F.col("equipment_id").cast("string"), F.lit("")),
        F.coalesce(F.col("raw_timestamp").cast("string"), F.lit("")),
        F.coalesce(F.col("raw_ac_power").cast("string"), F.lit("")),
        F.coalesce(F.col("raw_dc_power").cast("string"), F.lit("")),
        F.coalesce(F.col("raw_energy").cast("string"), F.lit(""))
    ]
    df_hashed = df_mapped.withColumn(
        "_record_hash",
        F.sha2(F.concat_ws("||", *hash_exprs), 256)
    )

    df_final = df_hashed \
        .withColumn("parsed_ts", F.to_timestamp(F.col("raw_timestamp"))) \
        .withColumn("year", F.coalesce(F.year(F.col("parsed_ts")), F.year(F.current_timestamp()))) \
        .withColumn("month", F.coalesce(F.month(F.col("parsed_ts")), F.month(F.current_timestamp()))) \
        .drop("parsed_ts")

    # Sanitize all column names to be Delta Lake compliant (no spaces, commas, semicolons, brackets, etc.)
    import re
    for col_name in df_final.columns:
        if col_name.startswith("_"):
            sanitized = "_" + re.sub(r'[\s,;{}()\n\t=]+', '_', col_name[1:]).strip('_')
        else:
            sanitized = re.sub(r'[\s,;{}()\n\t=]+', '_', col_name).strip('_')
        if sanitized != col_name:
            df_final = df_final.withColumnRenamed(col_name, sanitized)

    return df_final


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
    raw_prefix = "raw/pvdaq/"
    bronze_path = f"s3://{bucket}/bronze/pvdaq/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Bronze PVDAQ ingestion for run_date: {args['run_date']}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="pvdaq",
        dataset="pv_performance",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        import boto3
        import functools
        import re

        s3_client = boto3.client("s3")
        paginator = s3_client.get_paginator("list_objects_v2")
        csv_keys = []
        for page in paginator.paginate(Bucket=bucket, Prefix=raw_prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                # Skip sample files or metadata JSONs, process genuine site data CSVs
                if key.endswith(".csv") and "site_id=" in key:
                    csv_keys.append(key)

        logger.info(f"Discovered {len(csv_keys)} genuine PVDAQ CSV files in s3://{bucket}/{raw_prefix}")

        file_dfs = []
        for key in csv_keys:
            m_site = re.search(r"site_id=([^/]+)", key)
            site_id = m_site.group(1) if m_site else "2105"
            fname = key.split("/")[-1]
            s3_file_url = f"s3://{bucket}/{key}"
            logger.info(f"Reading PVDAQ file {fname} (site={site_id}) from {s3_file_url}")

            try:
                sdf = spark.read.option("header", "true").option("inferSchema", "true").csv(s3_file_url)

                # Extract equipment stream name, e.g. inv01, meter, environment_1, irradiance
                eq_match = re.search(r"\d+_([a-zA-Z0-9_]+?)_data\.csv", fname)
                eq_stream = eq_match.group(1) if eq_match else "telemetry"
                equipment_id = f"{site_id}_{eq_stream}"

                # Clean column names
                for c in sdf.columns:
                    cleaned = re.sub(r'[\s,;{}()\n\t=]+', '_', c.lower()).strip('_')
                    if cleaned != c:
                        sdf = sdf.withColumnRenamed(c, cleaned)

                if "system_id" not in sdf.columns and "site_id" not in sdf.columns:
                    sdf = sdf.withColumn("system_id", F.lit(site_id))
                if "equipment_id" not in sdf.columns:
                    sdf = sdf.withColumn("equipment_id", F.lit(equipment_id))
                sdf = sdf.withColumn("_file_name", F.lit(fname))

                transformed_df = transform_pvdaq_to_bronze(sdf, run_id=run_id)
                file_dfs.append(transformed_df)
            except Exception as e:
                logger.warning(f"Error reading or transforming {fname}: {e}")

        if file_dfs:
            df_final = functools.reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), file_dfs)
            input_count = df_final.count()
        else:
            logger.warning("No PVDAQ CSV files discovered or transformed.")
            df_final = None
            input_count = 0

        logger.info(f"Read and transformed {input_count} raw PVDAQ records across {len(file_dfs)} streams")
        audit.update_metrics(records_read=input_count)

        if input_count == 0 or df_final is None:
            logger.warning("No raw PVDAQ records found to process.")
            job.commit()
            return

        logger.info(f"Writing Bronze PVDAQ records to Delta Lake: {bronze_path}")
        if DeltaTable.isDeltaTable(spark, bronze_path):
            delta_target = DeltaTable.forPath(spark, bronze_path)
            target_cols = delta_target.toDF().columns
            t_hash = "record_hash" if "record_hash" in target_cols else "_record_hash"
            s_hash = "record_hash" if "record_hash" in df_final.columns else "_record_hash"
            delta_target.alias("target") \
                .merge(
                    df_final.alias("source"),
                    f"target.{t_hash} = source.{s_hash}"
                ) \
                .whenNotMatchedInsertAll() \
                .execute()
        else:
            df_final.write \
                .format("delta") \
                .partitionBy("year", "month") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .save(bronze_path)

        output_count = df_final.count()
        audit.update_metrics(records_written=output_count)
        logger.info(f"Bronze PVDAQ ingestion completed successfully. Written: {output_count}")

    job.commit()


if __name__ == "__main__":
    main()
