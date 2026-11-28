"""Bronze ingestion job for US EIA v2 operational solar generation data."""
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
    raw_path = f"s3://{bucket}/raw/eia/"
    bronze_path = f"s3://{bucket}/bronze/eia/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Bronze EIA ingestion for run_date: {args['run_date']}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="eia",
        dataset="electricity_data",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        import boto3
        import functools

        s3_client = boto3.client("s3")
        paginator = s3_client.get_paginator("list_objects_v2")

        # 1. Process Form 923 (Monthly Solar Generation)
        eia_923_keys = []
        for page in paginator.paginate(Bucket=bucket, Prefix="raw/eia/"):
            for o in page.get("Contents", []):
                k = o["Key"]
                if k.endswith(".json") and "retail_sales" not in k:
                    eia_923_keys.append(f"s3://{bucket}/{k}")

        logger.info(f"Discovered {len(eia_923_keys)} EIA Form 923 raw files.")
        form_923_dfs = []
        for file_url in eia_923_keys:
            try:
                sdf = spark.read.option("multiline", "true").json(file_url)
                if "records" in sdf.columns:
                    flat_df = sdf.select(F.explode("records").alias("data")).select("data.*")
                elif "response" in sdf.columns:
                    flat_df = sdf.select(F.explode("response.data").alias("data")).select("data.*")
                else:
                    flat_df = sdf
                if flat_df.count() > 0:
                    form_923_dfs.append(flat_df)
            except Exception as e:
                logger.warning(f"Error reading EIA 923 file {file_url}: {e}")

        if form_923_dfs:
            df_flat = functools.reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), form_923_dfs)
            input_count = df_flat.count()
        else:
            df_flat = None
            input_count = 0

        logger.info(f"Read {input_count} EIA Form 923 records across {len(form_923_dfs)} files")
        audit.update_metrics(records_read=input_count)

        if df_flat is not None and input_count > 0:
            df_clean = df_flat
            if "type-name" in df_clean.columns:
                df_clean = df_clean.withColumnRenamed("type-name", "type_name")
            if "generation-units" in df_clean.columns:
                df_clean = df_clean.withColumnRenamed("generation-units", "generation_units")

            existing_cols = set(df_clean.columns)

            location_col = "location" if "location" in existing_cols else ("stateid" if "stateid" in existing_cols else None)
            period_col = "period" if "period" in existing_cols else None
            generation_col = "generation" if "generation" in existing_cols else ("value" if "value" in existing_cols else None)
            fuel_col = "fueltypeid" if "fueltypeid" in existing_cols else None

            df_mapped = df_clean \
                .withColumn("location", F.col(location_col).cast("string") if location_col else F.lit("US")) \
                .withColumn("period", F.col(period_col).cast("string") if period_col else F.lit("1970-01")) \
                .withColumn("generation", F.col(generation_col).cast("double") if generation_col else F.lit(0.0)) \
                .withColumn("fueltypeid", F.col(fuel_col).cast("string") if fuel_col else F.lit("SUN"))

            df_with_meta = df_mapped \
                .withColumn("_ingest_timestamp", F.current_timestamp()) \
                .withColumn("_ingestion_run_id", F.lit(run_id)) \
                .withColumn("_source_system", F.lit("eia")) \
                .withColumn("_file_name", F.lit("eia_923_stream")) \
                .withColumn("_schema_version", F.lit("1.1"))

            hash_exprs = [
                F.coalesce(F.col("location").cast("string"), F.lit("")),
                F.coalesce(F.col("period").cast("string"), F.lit("")),
                F.coalesce(F.col("fueltypeid").cast("string"), F.lit("")),
                F.coalesce(F.col("generation").cast("string"), F.lit(""))
            ]
            if "sectorid" in existing_cols:
                hash_exprs.append(F.coalesce(F.col("sectorid").cast("string"), F.lit("")))

            df_hashed = df_with_meta.withColumn(
                "_record_hash",
                F.sha2(F.concat_ws("||", *hash_exprs), 256)
            )

            df_final = df_hashed.withColumn(
                "year",
                F.coalesce(F.substring(F.col("period"), 1, 4).cast("integer"), F.year(F.current_timestamp()))
            )

            logger.info(f"Writing Bronze EIA 923 to Delta: {bronze_path}")
            df_final.write \
                .format("delta") \
                .partitionBy("year") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(bronze_path)

            output_count = df_final.count()
            audit.update_metrics(records_written=output_count)
            logger.info(f"Bronze EIA 923 complete. Written: {output_count}")

        # 2. Process Form 861M (Retail Sales & Electricity Rates)
        retail_prefix = "raw/eia/retail_sales/"
        bronze_retail_path = f"s3://{bucket}/bronze/eia_retail_sales/"
        try:
            sdf_retail = spark.read.option("multiline", "true").json(f"s3://{bucket}/{retail_prefix}")
            if "response" in sdf_retail.columns:
                flat_retail = sdf_retail.select(F.explode("response.data").alias("data")).select("data.*")
                for c in ["price-units", "revenue-units", "sales-units", "customers-units"]:
                    if c in flat_retail.columns:
                        flat_retail = flat_retail.withColumnRenamed(c, c.replace("-", "_"))
                flat_retail = flat_retail \
                    .withColumn("year", F.substring(F.col("period"), 1, 4).cast("integer")) \
                    .withColumn("price", F.col("price").cast("double")) \
                    .withColumn("revenue", F.col("revenue").cast("double") if "revenue" in flat_retail.columns else F.lit(None).cast("double")) \
                    .withColumn("sales", F.col("sales").cast("double") if "sales" in flat_retail.columns else F.lit(None).cast("double")) \
                    .withColumn("customers", F.col("customers").cast("long") if "customers" in flat_retail.columns else F.lit(None).cast("long")) \
                    .withColumn("_ingest_timestamp", F.current_timestamp()) \
                    .withColumn("_source_system", F.lit("eia_861m"))

                logger.info(f"Writing Bronze EIA 861M to Delta: {bronze_retail_path}")
                flat_retail.write \
                    .format("delta") \
                    .partitionBy("year") \
                    .mode("overwrite") \
                    .option("overwriteSchema", "true") \
                    .save(bronze_retail_path)
                logger.info(f"Bronze EIA 861M complete. Written: {flat_retail.count()}")
        except Exception as retail_err:
            logger.warning(f"Skipping EIA 861M retail sales processing: {retail_err}")


    job.commit()


if __name__ == "__main__":
    main()
