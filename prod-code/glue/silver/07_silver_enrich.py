"""Silver enrichment job joining telemetry with weather, site metadata, and daytime calculation."""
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
from glue.utils.locations import FLEET_SITE_REGISTRY

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def calculate_daytime(df):
    """
    Derive accurate astronomical daytime flag (DEF-20).
    
    Priority:
    1. Solar zenith angle < 90 degrees (astronomical definition from NSRDB)
    2. Measured POA irradiance > 10 W/m2
    3. Solar local time estimated from site longitude / timezone offset
    """
    has_zenith = "solar_zenith_angle" in df.columns or "solar_zenith_angle_deg" in df.columns
    has_irradiance = "poa_irradiance" in df.columns or "poa_irradiance_w_m2" in df.columns or "irradiance_wm2" in df.columns
    has_lon = "longitude" in df.columns

    zenith_col = F.col("solar_zenith_angle_deg") if "solar_zenith_angle_deg" in df.columns else (
        F.col("solar_zenith_angle") if "solar_zenith_angle" in df.columns else None
    )
    irr_col = F.col("poa_irradiance_w_m2") if "poa_irradiance_w_m2" in df.columns else (
        F.col("poa_irradiance") if "poa_irradiance" in df.columns else (
            F.col("irradiance_wm2") if "irradiance_wm2" in df.columns else None
        )
    )

    if has_zenith and zenith_col is not None:
        daytime_expr = zenith_col < 90.0
    elif has_irradiance and irr_col is not None:
        daytime_expr = irr_col > 10.0
    elif has_lon:
        # Longitude solar hour: UTC hour + (longitude / 15 degrees per hour)
        local_solar_hour = (F.hour("event_timestamp_utc") + (F.col("longitude") / 15.0) + 24.0) % 24.0
        daytime_expr = (local_solar_hour >= 6.0) & (local_solar_hour <= 18.0)
    else:
        # Default US fleet timezone offset estimate (-7 UTC Mountain/Phoenix)
        local_hour = (F.hour("event_timestamp_utc") - 7 + 24) % 24
        daytime_expr = (local_hour >= 6) & (local_hour <= 18)

    return df.withColumn("is_daytime", F.coalesce(daytime_expr, F.lit(False)))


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
    silver_dedup_path = f"s3://{bucket}/silver/deduplicated/"
    silver_enrich_path = f"s3://{bucket}/silver/enriched/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Silver Enrichment for {args['run_date']}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="all",
        dataset="silver_enriched",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        try:
            df = spark.read.format("delta").load(silver_dedup_path)
        except Exception as e:
            logger.warning(f"Deduplicated path empty: {e}")
            job.commit()
            return

        audit.update_metrics(records_read=df.count())

        # 1. Truncate timestamp to hour for weather joins
        df_hour = df.withColumn(
            "event_hour",
            F.date_trunc("hour", F.col("event_timestamp_utc"))
        )

        # 2. Derive inverter efficiency
        if "ac_power_kw" in df.columns and "dc_power_kw" in df.columns:
            df_hour = df_hour.withColumn(
                "inverter_efficiency",
                F.when(
                    (F.col("dc_power_kw") > 0) & (F.col("ac_power_kw") >= 0),
                    F.least(F.lit(1.0), F.col("ac_power_kw") / F.col("dc_power_kw"))
                ).otherwise(None)
            )

        # 3. Derive accurate daytime flag (Fix DEF-20)
        df_enriched = calculate_daytime(df_hour)

        # 4. Standardize site metadata coordinates if missing (Canonical Registry)
        if "latitude" not in df_enriched.columns:
            lat_col = F.lit(None).cast("double")
            for sid, sinfo in FLEET_SITE_REGISTRY.items():
                lat_col = F.when(F.col("site_id") == sid, F.lit(sinfo["latitude"])).otherwise(lat_col)
            df_enriched = df_enriched.withColumn("latitude", lat_col)

        if "longitude" not in df_enriched.columns:
            lon_col = F.lit(None).cast("double")
            for sid, sinfo in FLEET_SITE_REGISTRY.items():
                lon_col = F.when(F.col("site_id") == sid, F.lit(sinfo["longitude"])).otherwise(lon_col)
            df_enriched = df_enriched.withColumn("longitude", lon_col)

        # 5. Write enriched Delta table
        df_enriched.write \
            .format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .save(silver_enrich_path)

        output_count = df_enriched.count()
        audit.update_metrics(records_written=output_count)
        logger.info(f"Silver Enrichment complete. Written: {output_count}")

    job.commit()


if __name__ == "__main__":
    main()
