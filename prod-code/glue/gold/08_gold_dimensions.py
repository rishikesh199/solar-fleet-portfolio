"""Gold layer transformation for Dimensions (dim_date, dim_site SCD2, dim_equipment, dim_system, dim_geography, dim_source, dim_weather_location, bridge_site_weather_location)."""
import logging
import sys
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, List

try:
    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql.types import IntegerType, StringType, DoubleType, DateType, TimestampType, BooleanType
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    F = None
    SparkSession = DataFrame = SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    IntegerType = StringType = DoubleType = DateType = TimestampType = BooleanType = None
    HAS_PYSPARK = False

from glue.utils.scd2 import apply_scd2
from glue.utils.audit import AuditLogger
from glue.utils.locations import (
    FLEET_SITE_REGISTRY,
    CANONICAL_WEATHER_LOCATIONS,
    get_canonical_fleet_site_data,
    get_canonical_equipment_data,
    get_canonical_geography_data,
    get_canonical_system_data,
    get_canonical_bridge_mappings,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def generate_dim_date(spark: Any, start_year: int = 2018, end_year: int = 2030) -> Any:
    """Generate calendar date dimension using standard datetime operations."""
    from datetime import date, timedelta
    start_date = date(start_year, 1, 1)
    end_date = date(end_year, 12, 31)
    delta = timedelta(days=1)

    dates = []
    curr = start_date
    while curr <= end_date:
        dates.append(curr)
        curr += delta

    rows = []
    for d in dates:
        rows.append({
            "date_key": int(d.strftime("%Y%m%d")),
            "calendar_date": d.isoformat(),
            "year": d.year,
            "quarter": (d.month - 1) // 3 + 1,
            "month": d.month,
            "month_name": d.strftime("%B"),
            "day_of_month": d.day,
            "day_of_week": d.isoweekday(),
            "day_name": d.strftime("%A"),
            "is_weekend": d.isoweekday() in [6, 7],
            "is_leap_year": (d.year % 4 == 0 and (d.year % 100 != 0 or d.year % 400 == 0))
        })

    return spark.createDataFrame(rows)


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
    gold_dim_path = f"s3://{bucket}/gold/dimensions/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Gold Dimensions Processing for {args['run_date']}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="gold_transform",
        dataset="dim_dimensions",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        # 1. Generate and write dim_date (2018-2030)
        df_date = generate_dim_date(spark, 2018, 2030)
        df_date.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f"{gold_dim_path}dim_date/")
        audit.update_metrics(records_written=df_date.count())
        logger.info("Wrote dim_date to Delta.")

        # 2. Build incoming dim_site from canonical fleet site registry
        fleet_site_data = get_canonical_fleet_site_data()
        incoming_site_df = spark.createDataFrame(fleet_site_data) \
            .withColumn("site_key", F.col("site_id").cast("integer")) \
            .withColumn("capacity_kw", F.col("nameplate_capacity_kw"))

        # Apply SCD2 for dim_site
        site_dim_path = f"{gold_dim_path}dim_site/"
        business_key_cols = ["site_id"]
        tracked_cols = ["site_name", "city", "state", "nameplate_capacity_kw", "module_type", "tracking_type", "tilt_deg", "azimuth_deg"]

        metrics = apply_scd2(
            spark=spark,
            current_table_path=site_dim_path,
            incoming_df=incoming_site_df,
            business_key_cols=business_key_cols,
            tracked_cols=tracked_cols
        )
        total_mutations = metrics.get("inserts", 0) + (metrics.get("updates", 0) * 2)
        audit.update_metrics(records_written=total_mutations)
        logger.info(f"dim_site SCD2 completed: {metrics}")

        # 3. Generate dim_equipment from canonical registry
        equipment_data = get_canonical_equipment_data()
        df_equip = spark.createDataFrame(equipment_data)
        df_equip.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f"{gold_dim_path}dim_equipment/")
        audit.update_metrics(records_written=df_equip.count())
        logger.info("Wrote dim_equipment to Delta.")

        # 4. Generate dim_source
        source_data = [
            {"source_key": 1, "source_name": "pvdaq", "description": "NREL OpenEDI PVDAQ Solar Telemetry"},
            {"source_key": 2, "source_name": "nsrdb", "description": "NREL National Solar Radiation Database PSM3"},
            {"source_key": 3, "source_name": "nasa_power", "description": "NASA POWER Meteorological and Solar API"},
            {"source_key": 4, "source_name": "eia", "description": "U.S. Energy Information Administration API v2"},
        ]
        df_source = spark.createDataFrame(source_data)
        df_source.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f"{gold_dim_path}dim_source/")
        logger.info("Wrote dim_source to Delta.")

        # 5. Generate dim_geography from canonical registry
        geography_data = get_canonical_geography_data()
        df_geography = spark.createDataFrame(geography_data)
        df_geography.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f"{gold_dim_path}dim_geography/")
        logger.info("Wrote dim_geography to Delta.")

        # 6. Generate dim_system from canonical registry
        system_data = get_canonical_system_data()
        df_system = spark.createDataFrame(system_data)
        df_system.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f"{gold_dim_path}dim_system/")
        logger.info("Wrote dim_system to Delta.")

        # 7. Generate dim_weather_location (Source-neutral canonical registry)
        weather_loc_data = [
            {
                "weather_location_key": loc["weather_location_key"],
                "location_id": loc["location_id"],
                "latitude": loc["latitude"],
                "longitude": loc["longitude"],
                "elevation": loc["elevation"],
                "timezone_name": loc["timezone_name"],
                "source": loc["source"]
            }
            for loc in CANONICAL_WEATHER_LOCATIONS
        ]
        df_weather_loc = spark.createDataFrame(weather_loc_data)
        df_weather_loc.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f"{gold_dim_path}dim_weather_location/")
        logger.info("Wrote dim_weather_location to Delta.")

        # 8. Generate bridge_site_weather_location (Deterministic Multi-Site Bridge)
        bridge_data = get_canonical_bridge_mappings()
        df_bridge = spark.createDataFrame(bridge_data)
        df_bridge.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f"{gold_dim_path}bridge_site_weather_location/")
        logger.info("Wrote bridge_site_weather_location to Delta.")

    job.commit()


if __name__ == "__main__":
    main()
