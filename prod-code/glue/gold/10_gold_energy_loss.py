"""Gold layer transformation for Energy Loss classification and root cause analysis."""
import logging
import sys
import uuid
from typing import Dict, Any

try:
    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession, DataFrame, Window
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    F = None
    SparkSession = DataFrame = Window = SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    HAS_PYSPARK = False

from glue.utils.audit import AuditLogger
from glue.utils.locations import FLEET_SITE_REGISTRY

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def classify_loss(df: Any) -> Any:
    """Classify energy loss into standard root-cause categories with 'Suspected:' prefix."""
    return df.withColumn(
        "loss_classification",
        F.when(
            (F.col("has_valid_weather") == False) | (F.col("daily_insolation_kwh_m2").isNull()) | (F.col("daily_insolation_kwh_m2") <= 0.1),
            F.lit("Suspected: INSUFFICIENT_WEATHER_DATA")
        ).when(F.col("avg_irradiance") < 200.0, F.lit("Suspected: LOW_IRRADIANCE"))
         .when(F.col("availability_pct") < 80.0, F.lit("Suspected: AVAILABILITY_GAP"))
         .when(F.col("data_gap_hours") > 2.0, F.lit("Suspected: DATA_GAP"))
         .when(
             (F.col("performance_ratio") < 0.65) & (F.col("avg_irradiance") >= 200.0),
             F.lit("Suspected: EQUIPMENT_UNDERPERFORMANCE")
         )
         .otherwise(F.lit("Suspected: NORMAL_OPERATION"))
    )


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

    from glue.utils.spark_optimization import (
        apply_aqe_runtime_config,
        build_partition_merge_predicate,
        compute_lookback_window,
        conditional_broadcast,
    )
    apply_aqe_runtime_config(spark)

    bucket = args['data_lake_bucket']
    environment = args['environment']
    gold_facts_path = f"s3://{bucket}/gold/facts/"
    gold_dim_path = f"s3://{bucket}/gold/dimensions/"
    loss_path = f"{gold_facts_path}fact_energy_loss/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    def _get_opt(name: str, default_val):
        for i, a in enumerate(sys.argv):
            if a == f"--{name}" and i + 1 < len(sys.argv):
                return sys.argv[i + 1]
            if a.startswith(f"--{name}="):
                return a.split("=", 1)[1]
        return default_val

    target_date_key = _get_opt("target_date_key", None)
    execution_mode = str(_get_opt("execution_mode", "standard")).strip().lower()
    lookback_opt = _get_opt("lookback_days", None)
    lookback_days = int(lookback_opt) if lookback_opt is not None else (3 if execution_mode == "incremental" else 1)

    target_date_keys = None
    if lookback_days > 1 and args.get("run_date"):
        target_date_keys = compute_lookback_window(args["run_date"], lookback_days=lookback_days, boundary_pad_days=0)["target_date_keys"]
    else:
        if not target_date_key and args.get("run_date"):
            clean_date = str(args["run_date"]).replace("-", "").strip()
            if len(clean_date) == 8 and clean_date.isdigit():
                target_date_key = clean_date
        if target_date_key is not None:
            target_date_keys = [int(target_date_key)]

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Gold Energy Loss calculation for {args['run_date']} (target_date_keys={target_date_keys}, lookback_days={lookback_days}), run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="gold_transform",
        dataset="fact_energy_loss",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        # 1. Read generation intervals and site dimensions
        try:
            df_gen = spark.read.format("delta").load(f"{gold_facts_path}fact_generation_interval/")
            if target_date_keys is not None:
                df_gen = df_gen.filter(F.col("date_key").isin(target_date_keys))
            df_site = spark.read.format("delta").load(f"{gold_dim_path}dim_site/").filter(F.col("is_current") == True)
        except Exception as e:
            logger.warning(f"Required input tables not found: {e}")
            job.commit()
            return

        audit.update_metrics(records_read=df_gen.count())

        # Load weather hourly to supply satellite GHI when on-site POA sensor is unmonitored
        df_weather_daily = None
        try:
            df_weather_hourly = spark.read.format("delta").load(f"{gold_facts_path}fact_weather_hourly/")
            if target_date_keys is not None:
                df_weather_hourly = df_weather_hourly.filter(F.col("date_key").isin(target_date_keys))
            df_weather_daily = df_weather_hourly.groupBy("weather_location_key", "date_key").agg(
                F.avg("ghi_w_m2").alias("weather_avg_ghi"),
                (F.sum("ghi_w_m2") / 1000.0).alias("weather_insolation_kwh_m2"),
                F.countDistinct(F.when(F.col("ghi_w_m2") > 10.0, F.col("event_timestamp_utc"))).alias("weather_daylight_hours")
            )
            logger.info("Loaded daily weather summary from fact_weather_hourly.")
        except Exception as e:
            logger.info(f"fact_weather_hourly not available: {e}")

        # Aggregate actual generation and daylight metrics by site and date
        daily_actual = df_gen.groupBy("site_key", "date_key").agg(
            F.sum("energy_kwh").alias("actual_generation_kwh"),
            F.avg("poa_irradiance").alias("avg_irradiance"),
            (F.sum(F.col("poa_irradiance") * 0.25) / 1000.0).alias("daily_insolation_kwh_m2"),
            F.countDistinct(F.when(F.col("ac_power_kw") > 0.05, F.col("event_timestamp_utc"))).alias("generating_daylight_intervals"),
            F.countDistinct("event_timestamp_utc").alias("total_telemetry_intervals"),
            F.lit(0.0).alias("data_gap_hours")
        ).withColumn(
            "weather_location_key",
            F.when(F.col("site_key") == 2105, F.lit(4))
             .when(F.col("site_key") == 1275, F.lit(3))
             .when(F.col("site_key") == 1202, F.lit(2))
             .when(F.col("site_key") == 10, F.lit(1))
             .otherwise(F.lit(None).cast("integer"))
        )

        # Join with weather daily using size-checked conditional broadcast
        if df_weather_daily is not None:
            df_weather_join, _, _ = conditional_broadcast(df_weather_daily, F, label="weather_daily")
            daily_actual = daily_actual.join(
                df_weather_join,
                on=["weather_location_key", "date_key"],
                how="left"
            )
        else:
            daily_actual = daily_actual \
                .withColumn("weather_avg_ghi", F.lit(None).cast("double")) \
                .withColumn("weather_insolation_kwh_m2", F.lit(None).cast("double")) \
                .withColumn("weather_daylight_hours", F.lit(None).cast("double"))

        # Compute effective insolation and defensible daylight availability
        expected_daylight = F.coalesce(
            F.when(F.col("weather_daylight_hours") > 0, F.col("weather_daylight_hours") * 4.0),
            F.lit(44.0)
        )
        with_weather = daily_actual.withColumn(
            "effective_insolation_kwh_m2",
            F.coalesce(
                F.when((F.col("daily_insolation_kwh_m2").isNotNull()) & (F.col("daily_insolation_kwh_m2") > 0.1), F.col("daily_insolation_kwh_m2")),
                F.col("weather_insolation_kwh_m2")
            )
        ).withColumn(
            "effective_avg_irradiance",
            F.coalesce(
                F.when((F.col("avg_irradiance").isNotNull()) & (F.col("avg_irradiance") > 0.0), F.col("avg_irradiance")),
                F.col("weather_avg_ghi")
            )
        ).withColumn(
            "availability_pct",
            F.least(
                F.lit(100.0),
                F.round((F.col("generating_daylight_intervals") / expected_daylight) * 100.0, 2)
            )
        )

        # Join with dim_site using size-checked conditional broadcast
        df_site_proj = df_site.select(
            F.col("site_key"),
            F.coalesce(F.col("nameplate_capacity_kw"), F.col("capacity_kw"), F.lit(110.0)).alias("capacity_kwp")
        )
        df_site_join, _, _ = conditional_broadcast(df_site_proj, F, label="dim_site")
        joined = with_weather.join(
            df_site_join,
            on="site_key",
            how="left"
        )

        # Expected energy calculation: Insolation (kWh/m2) * Capacity (kWp) * derate factor (0.85)
        with_expected = joined.withColumn(
            "has_valid_weather",
            (F.col("effective_insolation_kwh_m2").isNotNull()) & (F.col("effective_insolation_kwh_m2") > 0.1)
        ).withColumn(
            "modeled_expected_energy_kwh",
            F.when(
                F.col("has_valid_weather"),
                F.round(F.col("effective_insolation_kwh_m2") * F.col("capacity_kwp") * F.lit(0.85), 2)
            ).otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "expected_generation_kwh",
            F.col("modeled_expected_energy_kwh")
        ).withColumn(
            "energy_loss_kwh",
            F.when(
                F.col("has_valid_weather"),
                F.greatest(F.lit(0.0), F.col("expected_generation_kwh") - F.col("actual_generation_kwh"))
            ).otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "loss_percentage",
            F.when(
                F.col("has_valid_weather") & (F.col("expected_generation_kwh") > 0),
                F.round((F.col("energy_loss_kwh") / F.col("expected_generation_kwh")) * 100.0, 2)
            ).otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "performance_ratio",
            F.when(
                F.col("has_valid_weather") & (F.col("expected_generation_kwh") > 0),
                F.round(F.col("actual_generation_kwh") / (F.col("effective_insolation_kwh_m2") * F.col("capacity_kwp")), 4)
            ).otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "avg_irradiance",
            F.col("effective_avg_irradiance")
        )

        # Apply classification
        classified = classify_loss(with_expected).withColumn(
            "calculation_version", F.lit("1.0")
        ).select(
            "site_key",
            "date_key",
            "modeled_expected_energy_kwh",
            "expected_generation_kwh",
            "actual_generation_kwh",
            "energy_loss_kwh",
            "loss_percentage",
            "loss_classification",
            "calculation_version"
        ).dropDuplicates(["site_key", "date_key"])

        # Write fact_energy_loss using atomic, partition-scoped Delta MERGE
        logger.info(f"Writing fact_energy_loss to {loss_path} via Delta MERGE")
        if DeltaTable.isDeltaTable(spark, loss_path):
            delta_target = DeltaTable.forPath(spark, loss_path)
            merge_cond = "target.site_key = source.site_key AND target.date_key = source.date_key"
            if target_date_keys is not None:
                merge_cond = build_partition_merge_predicate(target_date_keys, ["site_key", "date_key"])
            delta_target.alias("target").merge(
                classified.alias("source"),
                merge_cond
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            classified.write.format("delta").partitionBy("date_key").mode("append").option("mergeSchema", "true").save(loss_path)
        output_count = classified.count()
        audit.update_metrics(records_written=output_count)
        logger.info(f"Gold Energy Loss calculation complete. Written: {output_count}")

    job.commit()


if __name__ == "__main__":
    main()
