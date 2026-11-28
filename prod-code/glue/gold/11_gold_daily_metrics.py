"""Gold layer transformation for daily plant metrics and equipment performance."""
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
from glue.utils.locations import FLEET_SITE_REGISTRY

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

    from glue.utils.spark_optimization import (
        apply_aqe_runtime_config,
        build_partition_merge_predicate,
        compute_lookback_window,
        conditional_broadcast,
    )
    apply_aqe_runtime_config(spark)

    bucket = args['data_lake_bucket']
    environment = args['environment']

    def _get_opt(name: str, default_val):
        for i, a in enumerate(sys.argv):
            if a == f"--{name}" and i + 1 < len(sys.argv):
                return sys.argv[i + 1]
            if a.startswith(f"--{name}="):
                return a.split("=", 1)[1]
        return default_val

    gold_facts_path = _get_opt("input_gold_facts_path", f"s3://{bucket}/gold/facts/")
    gold_dim_path = _get_opt("input_gold_dim_path", f"s3://{bucket}/gold/dimensions/")
    output_gold_prefix = _get_opt("output_gold_prefix", gold_facts_path)
    if not output_gold_prefix.endswith("/"):
        output_gold_prefix += "/"
    plant_daily_path = f"{output_gold_prefix}fact_plant_daily/"
    equip_perf_path = f"{output_gold_prefix}fact_equipment_performance/"
    lineage_bridge_path = _get_opt("lineage_bridge_path", f"s3://{bucket}/gold/lineage/bridge/")
    target_date_key = _get_opt("target_date_key", None)
    execution_mode = str(_get_opt("execution_mode", "standard")).strip().lower()
    lookback_opt = _get_opt("lookback_days", None)
    lookback_days = int(lookback_opt) if lookback_opt is not None else (14 if execution_mode == "incremental" else 1)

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
    target_site_key = _get_opt("target_site_key", None)

    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Gold Daily Metrics for {args['run_date']} (target_date_keys={target_date_keys}, lookback_days={lookback_days}), run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="gold_transform",
        dataset="fact_plant_daily",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        # 1. Read generation intervals and dim_site
        try:
            df_gen = spark.read.format("delta").load(f"{gold_facts_path}fact_generation_interval/")
            if target_date_keys is not None:
                df_gen = df_gen.filter(F.col("date_key").isin(target_date_keys))
            if target_site_key is not None:
                df_gen = df_gen.filter(F.col("site_key") == int(target_site_key))
            df_site = spark.read.format("delta").load(f"{gold_dim_path}dim_site/").filter(F.col("is_current") == True)
        except Exception as e:
            logger.warning(f"Required input tables missing: {e}")
            job.commit()
            return

        audit.update_metrics(records_read=df_gen.count())

        # 2. Aggregate plant daily metrics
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
            logger.info("Loaded daily weather summary from fact_weather_hourly in daily_metrics.")
        except Exception as e:
            logger.info(f"fact_weather_hourly not available: {e}")

        df_daily_raw = df_gen.groupBy("site_key", "date_key").agg(
            F.sum("energy_kwh").alias("daily_generation_kwh"),
            F.max("ac_power_kw").alias("peak_power_kw"),
            F.avg("poa_irradiance").alias("avg_irradiance_w_m2"),
            (F.sum(F.col("poa_irradiance") * 0.25) / 1000.0).alias("peak_sun_hours"),
            F.countDistinct(F.when(F.col("ac_power_kw") > 0.05, F.col("event_timestamp_utc"))).alias("generating_daylight_intervals"),
            F.countDistinct("event_timestamp_utc").alias("total_telemetry_intervals")
        ).withColumn(
            "weather_location_key",
            F.when(F.col("site_key") == 2105, F.lit(4))
             .when(F.col("site_key") == 1275, F.lit(3))
             .when(F.col("site_key") == 1202, F.lit(2))
             .when(F.col("site_key") == 10, F.lit(1))
             .otherwise(F.lit(None).cast("integer"))
        )

        if df_weather_daily is not None:
            df_weather_join, _, _ = conditional_broadcast(df_weather_daily, F, label="weather_daily")
            df_daily_raw = df_daily_raw.join(
                df_weather_join,
                on=["weather_location_key", "date_key"],
                how="left"
            )
        else:
            df_daily_raw = df_daily_raw \
                .withColumn("weather_avg_ghi", F.lit(None).cast("double")) \
                .withColumn("weather_insolation_kwh_m2", F.lit(None).cast("double")) \
                .withColumn("weather_daylight_hours", F.lit(None).cast("double"))

        expected_daylight = F.coalesce(
            F.when(F.col("weather_daylight_hours") > 0, F.col("weather_daylight_hours") * 4.0),
            F.lit(44.0)
        )

        with_effective_weather = df_daily_raw.withColumn(
            "effective_peak_sun_hours",
            F.when((F.col("peak_sun_hours").isNotNull()) & (F.col("peak_sun_hours") > 0.1), F.col("peak_sun_hours"))
             .otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "effective_avg_irradiance",
            F.when((F.col("avg_irradiance_w_m2").isNotNull()) & (F.col("avg_irradiance_w_m2") > 0.0), F.col("avg_irradiance_w_m2"))
             .otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "availability_pct",
            F.least(
                F.lit(100.0),
                F.round((F.col("generating_daylight_intervals") / expected_daylight) * 100.0, 2)
            )
        )

        # Join dim_site for verified capacity using size-checked conditional broadcast
        df_site_proj = df_site.select(
            F.col("site_key"),
            F.coalesce(F.col("nameplate_capacity_kw"), F.col("capacity_kw"), F.lit(110.0)).alias("capacity_kwp")
        )
        df_site_join, _, _ = conditional_broadcast(df_site_proj, F, label="dim_site")
        df_daily_site = with_effective_weather.join(
            df_site_join,
            on="site_key",
            how="left"
        )

        # Standardized Performance Ratio formula (IEC 61724 standard):
        # PR = actual_kwh / (insolation_kwh_m2 * capacity_kwp)
        # Note: Maui Site 2105 has no measured POA irradiance sensor. Under IEC 61724,
        # PR requires measured in-plane irradiance and must remain NULL when POA is unmonitored.
        # Expected generation is modeled from weather GHI insolation with 0.85 derate factor.
        df_daily_metrics = df_daily_site.withColumn(
            "has_measured_poa",
            (F.col("effective_peak_sun_hours").isNotNull()) & (F.col("effective_peak_sun_hours") > 0.1)
        ).withColumn(
            "modeled_insolation_kwh_m2",
            F.coalesce(
                F.when((F.col("effective_peak_sun_hours").isNotNull()) & (F.col("effective_peak_sun_hours") > 0.1), F.col("effective_peak_sun_hours")),
                F.col("weather_insolation_kwh_m2")
            )
        ).withColumn(
            "expected_generation_kwh",
            F.when(
                F.col("modeled_insolation_kwh_m2").isNotNull() & (F.col("modeled_insolation_kwh_m2") > 0.1),
                F.round(F.col("modeled_insolation_kwh_m2") * F.col("capacity_kwp") * 0.85, 2)
            ).otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "performance_ratio",
            F.when(
                F.col("has_measured_poa") & (F.col("capacity_kwp") > 0),
                F.round(F.col("daily_generation_kwh") / (F.col("effective_peak_sun_hours") * F.col("capacity_kwp")), 4)
            ).otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "capacity_factor",
            F.when(
                F.col("capacity_kwp") > 0,
                F.round(F.col("daily_generation_kwh") / (F.col("capacity_kwp") * 24.0), 4)
            ).otherwise(0.0)
        ).withColumn(
            "specific_yield_kwh_kwp",
            F.when(
                F.col("capacity_kwp") > 0,
                F.round(F.col("daily_generation_kwh") / F.col("capacity_kwp"), 2)
            ).otherwise(0.0)
        ).withColumn(
            "avg_irradiance_w_m2",
            F.col("effective_avg_irradiance")
        ).withColumn(
            "peak_sun_hours",
            F.col("effective_peak_sun_hours")
        )

        # Plant fleet ranking by PR for each date
        rank_window = Window.partitionBy("date_key").orderBy(F.col("performance_ratio").desc())
        fact_plant_daily = df_daily_metrics.withColumn("plant_rank", F.rank().over(rank_window)).select(
            "site_key", "date_key", "daily_generation_kwh", "expected_generation_kwh",
            "peak_power_kw", "performance_ratio", "capacity_factor", "specific_yield_kwh_kwp",
            "avg_irradiance_w_m2", "peak_sun_hours", "availability_pct", "plant_rank"
        ).dropDuplicates(["site_key", "date_key"])

        # Write fact_plant_daily using atomic, partition-scoped Delta MERGE
        logger.info(f"Writing fact_plant_daily to {plant_daily_path} via Delta MERGE")
        if DeltaTable.isDeltaTable(spark, plant_daily_path):
            delta_plant = DeltaTable.forPath(spark, plant_daily_path)
            merge_cond = "target.site_key = source.site_key AND target.date_key = source.date_key"
            if target_date_keys is not None:
                merge_cond = build_partition_merge_predicate(target_date_keys, ["site_key", "date_key"])
            delta_plant.alias("target").merge(
                fact_plant_daily.alias("source"),
                merge_cond
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            fact_plant_daily.write.format("delta").partitionBy("date_key").mode("append").option("mergeSchema", "true").save(plant_daily_path)
        
        # Standardized export to published Parquet layer for analytics consumers
        try:
            latest_plant_path = f"s3://{bucket}/gold/published/fact_plant_daily/latest/data/"
            fact_plant_daily.write.mode("overwrite").parquet(latest_plant_path)
        except Exception as p_err:
            logger.warning(f"Export to gold/published/fact_plant_daily: {p_err}")

        audit.update_metrics(records_written=fact_plant_daily.count())

        # 3. Build fact_equipment_performance
        df_equip_raw = df_gen.filter(F.col("equipment_key").isNotNull()).groupBy("equipment_key", "date_key").agg(
            F.sum("energy_kwh").alias("daily_generation_kwh"),
            F.avg("inverter_efficiency").alias("avg_efficiency_pct"),
            F.least(
                F.lit(24.0),
                F.round(F.countDistinct(F.when(F.col("ac_power_kw") > 0.05, F.col("event_timestamp_utc"))) * 0.25, 2)
            ).alias("operating_hours"),
            F.max("ac_power_kw").alias("max_power_kw")
        ).withColumn(
            "anomaly_flag",
            F.when(F.col("avg_efficiency_pct").isNull(), F.lit(False))
             .when(F.col("avg_efficiency_pct") < 0.85, F.lit(True))
             .otherwise(F.lit(False))
        ).withColumn(
            "anomaly_type",
            F.when(F.col("avg_efficiency_pct").isNull(), F.lit("NOT_EVALUABLE_MISSING_DC_SENSOR"))
             .when(F.col("avg_efficiency_pct") < 0.80, F.lit("LOW_EFFICIENCY"))
             .when(F.col("operating_hours") < 2.0, F.lit("LOW_UPTIME"))
             .otherwise(F.lit("NORMAL"))
        ).select(
            "equipment_key", "date_key", "daily_generation_kwh",
            "avg_efficiency_pct", "operating_hours", "max_power_kw",
            "anomaly_flag", "anomaly_type"
        ).dropDuplicates(["equipment_key", "date_key"])

        # Write fact_equipment_performance using atomic, partition-scoped Delta MERGE
        logger.info(f"Writing fact_equipment_performance to {equip_perf_path} via Delta MERGE")
        if DeltaTable.isDeltaTable(spark, equip_perf_path):
            delta_equip = DeltaTable.forPath(spark, equip_perf_path)
            merge_cond = "target.equipment_key = source.equipment_key AND target.date_key = source.date_key"
            if target_date_keys is not None:
                merge_cond = build_partition_merge_predicate(target_date_keys, ["equipment_key", "date_key"])
            delta_equip.alias("target").merge(
                df_equip_raw.alias("source"),
                merge_cond
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            df_equip_raw.write.format("delta").partitionBy("date_key").mode("append").option("mergeSchema", "true").save(equip_perf_path)

        # Standardized export to published Parquet layer for analytics consumers
        try:
            latest_equip_path = f"s3://{bucket}/gold/published/fact_equipment_performance/latest/data/"
            df_equip_raw.write.mode("overwrite").parquet(latest_equip_path)
        except Exception as e_err:
            logger.warning(f"Export to gold/published/fact_equipment_performance: {e_err}")

        audit.update_metrics(records_written=df_equip_raw.count())

        # 4. Publish Reverse Lineage Bridge for Gold KPIs (REQ-03)
        try:
            from glue.utils.lineage import publish_gold_daily_lineage_spark
            logger.info(f"Publishing Gold Daily Reverse Lineage Bridge to {lineage_bridge_path}")
            df_lineage = publish_gold_daily_lineage_spark(
                spark=spark,
                fact_plant_daily=fact_plant_daily,
                df_gen=df_gen,
                df_weather_daily=df_weather_daily,
                target_lineage_path=lineage_bridge_path,
                run_id=run_id,
                target_date_keys=target_date_keys,
            )
            logger.info("Reverse Lineage Bridge published successfully.")
        except Exception as e:
            logger.warning(f"Lineage bridge publication skipped or failed: {e}")

        logger.info("Gold daily metrics job completed successfully.")

    job.commit()


if __name__ == "__main__":
    main()
