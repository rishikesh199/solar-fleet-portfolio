"""
AWS Glue 4.0 Job — Stage 1 Isolated 10 GB Benchmark Job (Canonical Multi-Source Dense Fleet)
Enterprise Solar Fleet Data Platform

Workload Target: 10 GB (83,333,333 rows)
Hardware Allocation: 5 Workers (G.1X, 5 DPUs)
Shuffle Partitions: 200

Remediation Highlights:
1. Dense 100-Site Fleet Timestamp Model (Items 1 & 3):
   - Realistic 2-year calendar window: 2020-01-01 to 2021-12-31 (731 days = 24 months = 70,176 intervals)
   - Multi-sensor simultaneity: ~831 devices reporting concurrently per 15-minute interval at 10 GB scale
   - Eliminates multi-century timestamp drift (spans exactly 24 months, not 416 years)
   - Natural Parquet Sizing: 2.43M rows per month yields healthy 70–90 MiB files per partition

2. NASA POWER Gold Integration (Item 2):
   - Integrates NASA POWER meteorology into Gold fact tables alongside NSRDB
   - fact_weather_hourly: Dual-source hourly weather with explicit source_system lineage ('nsrdb' & 'nasa_power')
   - fact_weather_daily: Dual-source daily insolation and temperature reconciliation

3. EIA Non-Collinear State-Month Business Grain (Item 4):
   - Cross-product state-month generation: 4 states x 24 months = 96 distinct observations
   - Proves state-level monthly benchmark grain without collinearity defects

4. Solar Domain & Sensor Invariants:
   - Canonical Fleet Sites: 10 (Golden), 1202 (Denver), 1275 (Phoenix), 2105 (Maui)
   - Real Maui Site 2105 Semantics: Preserves unmonitored sensors (DC power, POA irradiance, ambient temp, module temp are NULL)
   - PR Integrity: Actual PR is strictly NULL for unmonitored sites; regional weather ratio proxy isolated in separate column

5. Strict Data Isolation:
   - Explicit synthetic tagging: `is_synthetic = True`, `benchmark_run_id = <run_id>`
   - Isolated I/O prefix: `s3://<bucket>/scale-tests/run_<run_id>/`
   - Zero modification to normal operational DEV or Redshift serving tables
"""

import sys
import os
import time
import json
import logging
from datetime import datetime, timezone

from pyspark.context import SparkContext
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, IntegerType, BooleanType, TimestampType
)

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BenchmarkStage1")

# 1. Parse Parameters
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "benchmark_run_id",
        "data_lake_bucket",
        "environment",
    ]
)

# Target GB defaults to 10.0 for Stage 1 unless specified
target_gb = 10.0
for arg in sys.argv:
    if arg.startswith("--target_gb="):
        try:
            target_gb = float(arg.split("=")[1])
        except ValueError:
            target_gb = 10.0

job_name = args["JOB_NAME"]
benchmark_run_id = args["benchmark_run_id"]
bucket = args["data_lake_bucket"]
env = args.get("environment", "dev")

logger.info(f"INIT STAGE 1 DENSE BENCHMARK: Job={job_name}, RunID={benchmark_run_id}, Bucket={bucket}, TargetGB={target_gb}")

# 2. Initialize Spark with Delta & AQE
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(job_name, args)

# Spark & Delta Performance Tuning Configuration
spark.conf.set("spark.sql.shuffle.partitions", "200" if target_gb >= 10.0 else "50")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")

start_timestamp = time.time()
metrics = {
    "stage": 1,
    "benchmark_run_id": benchmark_run_id,
    "target_gb": target_gb,
    "model_type": "DENSE_FLEET_2YEAR",
    "start_time": datetime.now(timezone.utc).isoformat(),
    "phases": {},
}

# 3. Define Strict Isolated Prefixes
base_prefix = f"s3://{bucket}/scale-tests/run_{benchmark_run_id}/"
bronze_prefix = f"{base_prefix}bronze/"
silver_prefix = f"{base_prefix}silver/"
gold_prefix = f"{base_prefix}gold/"
output_prefix = f"{base_prefix}output/"

logger.info(f"Strict isolation prefix confirmed: {base_prefix}")

# Dense 100-Site Fleet Registry Bridge (Deterministic Regional Mapping)
# First 4 sites match Canonical Fleet; Sites 5 to 100 map cyclically to Locations 1-4
site_registry_data = [
    {"site_id": "10", "site_name": "NREL RSF Rooftop", "capacity_kw": 100.0, "weather_location_key": 1, "city": "Golden", "state": "CO", "has_poa": True},
    {"site_id": "1202", "site_name": "Denver Solar Canopy", "capacity_kw": 250.0, "weather_location_key": 2, "city": "Denver", "state": "CO", "has_poa": True},
    {"site_id": "1275", "site_name": "Phoenix Solar Array", "capacity_kw": 500.0, "weather_location_key": 3, "city": "Phoenix", "state": "AZ", "has_poa": True},
    {"site_id": "2105", "site_name": "Maui Ocean Center PV", "capacity_kw": 110.0, "weather_location_key": 4, "city": "Maui", "state": "HI", "has_poa": False},
]
# Add Sites 5 to 100 mapped deterministically to canonical regions 1-4
for s_num in range(5, 101):
    loc_key = ((s_num - 1) % 4) + 1
    loc_meta = {1: ("Golden", "CO"), 2: ("Denver", "CO"), 3: ("Phoenix", "AZ"), 4: ("Maui", "HI")}[loc_key]
    site_registry_data.append({
        "site_id": f"SYN_SITE_{s_num:04d}",
        "site_name": f"Fleet Solar Array {s_num:04d}",
        "capacity_kw": 100.0 + (s_num % 10) * 50.0,
        "weather_location_key": loc_key,
        "city": loc_meta[0],
        "state": loc_meta[1],
        "has_poa": (loc_key != 4),  # Maui region lacks on-site POA sensors
    })

bridge_schema = StructType([
    StructField("site_id", StringType(), False),
    StructField("site_name", StringType(), False),
    StructField("capacity_kw", DoubleType(), False),
    StructField("weather_location_key", IntegerType(), False),
    StructField("city", StringType(), False),
    StructField("state", StringType(), False),
    StructField("has_poa", BooleanType(), False),
])

df_canonical_bridge = spark.createDataFrame(site_registry_data, bridge_schema)

try:
    # =========================================================================
    # PHASE 1: SYNTHETIC FOUR-SOURCE DATA GENERATION (DENSE 2-YEAR MODEL)
    # =========================================================================
    p1_start = time.time()

    total_rows = int((target_gb * 1_000_000_000) // 120)  # ~83,333,333 rows for 10 GB
    pvdaq_rows = int(total_rows * 0.70)
    nsrdb_rows = int(total_rows * 0.20)
    nasa_rows = int(total_rows * 0.08)
    eia_rows = total_rows - (pvdaq_rows + nsrdb_rows + nasa_rows)

    # Dense 2-year interval parameters:
    # 2020-01-01 to 2021-12-31 = 731 days = 70,176 15-minute intervals
    TOTAL_15MIN_INTERVALS = 70176
    TOTAL_HOURLY_INTERVALS = 17544  # 731 days * 24 hours

    logger.info(f"Phase 1: Generating Dense 2-Year 4-Source Records (Target {target_gb} GB): "
                f"PVDAQ={pvdaq_rows:,}, NSRDB={nsrdb_rows:,}, NASA={nasa_rows:,}, EIA={eia_rows:,}")

    # 1A. Generate Dense PVDAQ Telemetry across 100 Sites
    num_pvdaq_parts = max(10, pvdaq_rows // 2_000_000)
    df_pvdaq_raw = spark.range(0, pvdaq_rows, 1, numPartitions=num_pvdaq_parts).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        # Interval index cycles strictly within the 70,176 intervals (2020-01-01 to 2021-12-31)
        (F.col("id") % TOTAL_15MIN_INTERVALS).alias("interval_idx"),
        # Device index represents concurrent reporting sensors across the 100-site fleet
        (F.col("id") / TOTAL_15MIN_INTERVALS).cast("int").alias("device_idx")
    ).select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        # Map device_idx % 100 to site_id (Canonical sites 10, 1202, 1275, 2105 for first 4)
        F.when(F.col("device_idx") % 100 == 0, F.lit("10"))
         .when(F.col("device_idx") % 100 == 1, F.lit("1202"))
         .when(F.col("device_idx") % 100 == 2, F.lit("1275"))
         .when(F.col("device_idx") % 100 == 3, F.lit("2105"))
         .otherwise(F.concat(F.lit("SYN_SITE_"), F.format_string("%04d", (F.col("device_idx") % 100) + 1))).alias("site_id"),
        F.concat(F.lit("INV_"), F.format_string("%04d", (F.col("device_idx") % 100) + 1), F.lit("_"), (F.col("device_idx") / 100).cast("int")).alias("equipment_id"),
        # Timestamp bounded strictly between 2020-01-01 and 2021-12-31
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 15 MINUTES") * F.col("interval_idx")).alias("raw_timestamp"),
        # Diurnal solar curve (24 to 72 intervals in day)
        F.when(
            (F.col("interval_idx") % 96 >= 24) & (F.col("interval_idx") % 96 <= 72),
            F.round(F.sin((F.col("interval_idx") % 96 - 24) * 3.14159 / 48.0) * 100.0 + F.rand(42) * 5.0, 3)
        ).otherwise(F.lit(0.0)).alias("raw_ac_power"),
        # Strict Unmonitored DC Contract (NULL)
        F.lit(None).cast(DoubleType()).alias("raw_dc_power"),
        # Real Maui Site 2105 (and Maui region) has NO on-site POA sensor (Strictly NULL)
        F.when(F.col("device_idx") % 4 == 3, F.lit(None).cast(DoubleType()))
         .when(
            (F.col("interval_idx") % 96 >= 24) & (F.col("interval_idx") % 96 <= 72),
            F.round(F.sin((F.col("interval_idx") % 96 - 24) * 3.14159 / 48.0) * 1000.0 + F.rand(43) * 20.0, 2)
         ).otherwise(F.lit(0.0)).alias("raw_poa_irradiance"),
        F.when(F.col("device_idx") % 4 == 3, F.lit(None).cast(DoubleType()))
         .otherwise(F.round(F.lit(20.0) + F.rand(44) * 15.0, 2)).alias("raw_ambient_temp"),
        F.when(F.col("device_idx") % 4 == 3, F.lit(None).cast(DoubleType()))
         .otherwise(F.round(F.lit(25.0) + F.rand(45) * 25.0, 2)).alias("raw_module_temp"),
        F.lit("SYNTHETIC_GENERATOR").alias("source_system")
    )
    pvdaq_bronze_path = f"{bronze_prefix}pvdaq/"
    df_pvdaq_raw.write.format("delta").mode("overwrite").save(pvdaq_bronze_path)

    # 1B. Generate NSRDB Solar Irradiance (Dense 2-Year Hourly Grid for 4 Locations)
    num_nsrdb_parts = max(6, nsrdb_rows // 2_000_000)
    df_nsrdb_raw = spark.range(0, nsrdb_rows, 1, numPartitions=num_nsrdb_parts).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        ((F.col("id") % 4) + 1).cast("int").alias("weather_location_key"),
        ((F.col("id") / 4) % TOTAL_HOURLY_INTERVALS).cast("int").alias("hour_idx")
    ).select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        F.col("weather_location_key"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 1 HOUR") * F.col("hour_idx")).alias("raw_timestamp"),
        F.when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 950.0 + F.rand(46) * 15.0, 2)
        ).otherwise(F.lit(0.0)).alias("ghi"),
        F.when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 850.0, 2)
        ).otherwise(F.lit(0.0)).alias("dni"),
        F.when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 150.0, 2)
        ).otherwise(F.lit(0.0)).alias("dhi"),
        F.round(F.lit(15.0) + F.rand(47) * 20.0, 2).alias("air_temperature"),
        F.round(F.lit(2.5) + F.rand(48) * 5.0, 2).alias("wind_speed"),
        F.round(F.lit(950.0) + F.rand(49) * 50.0, 2).alias("surface_pressure"),
        F.lit("nsrdb").alias("source_system")
    )
    nsrdb_bronze_path = f"{bronze_prefix}nsrdb/"
    df_nsrdb_raw.write.format("delta").mode("overwrite").save(nsrdb_bronze_path)

    # 1C. Generate NASA POWER Meteorology (Dense 2-Year Hourly Grid for 4 Locations)
    num_nasa_parts = max(4, nasa_rows // 2_000_000)
    df_nasa_raw = spark.range(0, nasa_rows, 1, numPartitions=num_nasa_parts).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        ((F.col("id") % 4) + 1).cast("int").alias("weather_location_key"),
        ((F.col("id") / 4) % TOTAL_HOURLY_INTERVALS).cast("int").alias("hour_idx")
    ).select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        F.col("weather_location_key"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 1 HOUR") * F.col("hour_idx")).alias("raw_timestamp"),
        # Sentinel injection (-999.0) to test sanitizer
        F.when(
            F.col("hour_idx") % 2500 == 0, F.lit(-999.0)
        ).when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 920.0 + F.rand(50) * 10.0, 2)
        ).otherwise(F.lit(0.0)).alias("allsky_sfc_sw_dwn"),
        F.round(F.lit(14.0) + F.rand(51) * 18.0, 2).alias("t2m"),
        F.round(F.lit(2.0) + F.rand(52) * 4.0, 2).alias("ws2m"),
        F.round(F.lit(95.0) + F.rand(53) * 5.0, 2).alias("ps"),
        F.lit("nasa_power").alias("source_system")
    )
    nasa_bronze_path = f"{bronze_prefix}nasa_power/"
    df_nasa_raw.write.format("delta").mode("overwrite").save(nasa_bronze_path)

    # 1D. Generate EIA Monthly Grid Generation (4 States x 24 Months = 96 Combinations)
    num_eia_parts = 2
    df_eia_raw = spark.range(0, eia_rows, 1, numPartitions=num_eia_parts).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        (F.col("id") % 24).alias("month_offset"),
        ((F.col("id") / 24) % 4).cast("int").alias("state_idx")
    ).select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        F.when(F.col("month_offset") < 12, F.concat(F.lit("2020-"), F.format_string("%02d", F.col("month_offset") + 1)))
         .otherwise(F.concat(F.lit("2021-"), F.format_string("%02d", F.col("month_offset") - 11))).alias("period"),
        F.when(F.col("state_idx") == 0, F.lit("CO"))
         .when(F.col("state_idx") == 1, F.lit("AZ"))
         .when(F.col("state_idx") == 2, F.lit("HI"))
         .otherwise(F.lit("CA")).alias("state"),
        F.lit("SUN").alias("fueltypeid"),
        F.round(F.lit(250.0) + F.rand(54) * 100.0, 2).alias("generation"),
        F.lit("thousand megawatthours").alias("units"),
        F.lit("eia").alias("source_system")
    )
    eia_bronze_path = f"{bronze_prefix}eia/"
    df_eia_raw.write.format("delta").mode("overwrite").save(eia_bronze_path)

    p1_duration = time.time() - p1_start
    metrics["phases"]["phase1_bronze"] = {
        "duration_sec": round(p1_duration, 2),
        "total_rows_generated": total_rows,
        "pvdaq_rows": pvdaq_rows,
        "nsrdb_rows": nsrdb_rows,
        "nasa_rows": nasa_rows,
        "eia_rows": eia_rows,
    }
    logger.info(f"Phase 1 Bronze completed in {p1_duration:.2f}s")

    # =========================================================================
    # PHASE 2: FOUR-SOURCE SILVER STANDARDIZATION & REPARTITIONING
    # =========================================================================
    p2_start = time.time()

    # 2A. Standardize PVDAQ Telemetry
    df_pvdaq_b = spark.read.format("delta").load(pvdaq_bronze_path)
    pvdaq_silver = df_pvdaq_b.withColumn(
        "event_timestamp_utc", F.col("raw_timestamp")
    ).withColumn(
        "year", F.year("raw_timestamp")
    ).withColumn(
        "month", F.month("raw_timestamp")
    ).withColumn(
        "date_key", F.date_format("raw_timestamp", "yyyyMMdd").cast("int")
    ).withColumn(
        "calendar_date", F.to_date("raw_timestamp")
    ).withColumn(
        "ac_power_kw", F.col("raw_ac_power")
    ).withColumn(
        "dc_power_kw", F.col("raw_dc_power")
    ).withColumn(
        "interval_duration_hours", F.lit(0.25)
    ).withColumn(
        "energy_kwh", F.round(F.col("raw_ac_power") * F.lit(0.25), 4)
    ).withColumn(
        "poa_irradiance_w_m2", F.col("raw_poa_irradiance")
    ).withColumn(
        "ambient_temp_c", F.col("raw_ambient_temp")
    ).withColumn(
        "module_temp_c", F.col("raw_module_temp")
    ).withColumn(
        "is_daytime", F.when(F.col("raw_ac_power") > 0.05, F.lit(True)).otherwise(F.lit(False))
    ).withColumn(
        "data_quality_flag",
        F.when(F.col("site_id") == "2105", F.lit("UNMONITORED_POA_DC_MAUI"))
         .otherwise(F.lit("VALID"))
    )

    pvdaq_silver_path = f"{silver_prefix}pvdaq/"
    pvdaq_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(pvdaq_silver_path)

    # 2B. Standardize NSRDB Solar Irradiance
    df_nsrdb_b = spark.read.format("delta").load(nsrdb_bronze_path)
    nsrdb_silver = df_nsrdb_b.withColumn(
        "event_timestamp_utc", F.col("raw_timestamp")
    ).withColumn(
        "year", F.year("raw_timestamp")
    ).withColumn(
        "month", F.month("raw_timestamp")
    ).withColumn(
        "date_key", F.date_format("raw_timestamp", "yyyyMMdd").cast("int")
    ).withColumn(
        "calendar_date", F.to_date("raw_timestamp")
    ).withColumn(
        "ghi_w_m2", F.greatest(F.lit(0.0), F.col("ghi"))
    ).withColumn(
        "dni_w_m2", F.greatest(F.lit(0.0), F.col("dni"))
    ).withColumn(
        "dhi_w_m2", F.greatest(F.lit(0.0), F.col("dhi"))
    ).withColumn(
        "air_temp_c", F.col("air_temperature")
    ).withColumn(
        "wind_speed_m_s", F.col("wind_speed")
    ).withColumn(
        "surface_pressure_hpa", F.col("surface_pressure")
    )

    nsrdb_silver_path = f"{silver_prefix}nsrdb/"
    nsrdb_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(nsrdb_silver_path)

    # 2C. Standardize NASA POWER Meteorology
    df_nasa_b = spark.read.format("delta").load(nasa_bronze_path)
    nasa_silver = df_nasa_b.withColumn(
        "event_timestamp_utc", F.col("raw_timestamp")
    ).withColumn(
        "year", F.year("raw_timestamp")
    ).withColumn(
        "month", F.month("raw_timestamp")
    ).withColumn(
        "date_key", F.date_format("raw_timestamp", "yyyyMMdd").cast("int")
    ).withColumn(
        "calendar_date", F.to_date("raw_timestamp")
    ).withColumn(
        "allsky_sfc_sw_dwn_w_m2",
        F.when(F.col("allsky_sfc_sw_dwn") < 0.0, F.lit(None).cast(DoubleType()))
         .otherwise(F.col("allsky_sfc_sw_dwn"))
    ).withColumn(
        "air_temp_c", F.col("t2m")
    ).withColumn(
        "wind_speed_m_s", F.col("ws2m")
    ).withColumn(
        "surface_pressure_hpa", (F.col("ps") * 10.0)
    )

    nasa_silver_path = f"{silver_prefix}nasa_power/"
    nasa_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(nasa_silver_path)

    # 2D. Standardize EIA Monthly Benchmark
    df_eia_b = spark.read.format("delta").load(eia_bronze_path)
    eia_silver = df_eia_b.withColumn(
        "year", F.substring(F.col("period"), 1, 4).cast("int")
    ).withColumn(
        "month", F.substring(F.col("period"), 6, 2).cast("int")
    ).withColumn(
        "generation_mwh", (F.col("generation") * 1000.0)
    )

    eia_silver_path = f"{silver_prefix}eia/"
    eia_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(eia_silver_path)

    p2_duration = time.time() - p2_start
    metrics["phases"]["phase2_silver"] = {
        "duration_sec": round(p2_duration, 2),
        "silver_pvdaq_path": pvdaq_silver_path,
        "silver_nsrdb_path": nsrdb_silver_path,
        "silver_nasa_path": nasa_silver_path,
        "silver_eia_path": eia_silver_path,
    }
    logger.info(f"Phase 2 Silver completed in {p2_duration:.2f}s")

    # =========================================================================
    # PHASE 3: GOLD AGGREGATIONS & DUAL-SOURCE WEATHER INTEGRATION (Item 2)
    # =========================================================================
    p3_start = time.time()

    # 3A. Plant Daily Fact
    pvdaq_silver_df = spark.read.format("delta").load(pvdaq_silver_path)
    gold_plant_daily = pvdaq_silver_df.groupBy("site_id", "calendar_date", "date_key").agg(
        F.sum("energy_kwh").alias("daily_generation_kwh"),
        F.max("ac_power_kw").alias("peak_power_kw"),
        F.avg("poa_irradiance_w_m2").alias("avg_poa_irradiance"),
        F.count("*").alias("interval_count"),
        F.count(F.col("dc_power_kw")).alias("non_null_dc_count"),
        F.lit(benchmark_run_id).alias("benchmark_run_id")
    )
    gold_plant_daily_path = f"{gold_prefix}fact_plant_daily/"
    gold_plant_daily.write.format("delta").mode("overwrite").save(gold_plant_daily_path)

    # 3B. Dual-Source Hourly Weather Fact (NSRDB + NASA POWER) - Full Lineage
    nsrdb_silver_df = spark.read.format("delta").load(nsrdb_silver_path)
    nasa_silver_df = spark.read.format("delta").load(nasa_silver_path)

    weather_hourly_nsrdb = nsrdb_silver_df.select(
        "weather_location_key", "date_key", "event_timestamp_utc",
        "ghi_w_m2", "dni_w_m2", "dhi_w_m2",
        "air_temp_c", "wind_speed_m_s", "surface_pressure_hpa",
        F.lit(None).cast(DoubleType()).alias("allsky_sfc_sw_dwn_w_m2"),
        F.lit("nsrdb").alias("source_system")
    )
    weather_hourly_nasa = nasa_silver_df.select(
        "weather_location_key", "date_key", "event_timestamp_utc",
        F.lit(None).cast(DoubleType()).alias("ghi_w_m2"),
        F.lit(None).cast(DoubleType()).alias("dni_w_m2"),
        F.lit(None).cast(DoubleType()).alias("dhi_w_m2"),
        "air_temp_c", "wind_speed_m_s", "surface_pressure_hpa",
        "allsky_sfc_sw_dwn_w_m2",
        F.lit("nasa_power").alias("source_system")
    )
    gold_weather_hourly = weather_hourly_nsrdb.unionByName(weather_hourly_nasa)
    gold_weather_hourly_path = f"{gold_prefix}fact_weather_hourly/"
    gold_weather_hourly.write.format("delta").mode("overwrite").save(gold_weather_hourly_path)

    # 3C. Dual-Source Daily Weather Fact (Reconciling NSRDB Insolation & NASA Meteorology)
    gold_nsrdb_daily = nsrdb_silver_df.groupBy("weather_location_key", "calendar_date", "date_key").agg(
        F.sum("ghi_w_m2").alias("daily_insolation_nsrdb_wh_m2"),
        F.avg("ghi_w_m2").alias("avg_ghi_w_m2"),
        F.avg("air_temp_c").alias("avg_air_temp_nsrdb_c"),
        F.max("wind_speed_m_s").alias("max_wind_speed_m_s")
    )
    gold_nasa_daily = nasa_silver_df.groupBy("weather_location_key", "calendar_date", "date_key").agg(
        F.sum("allsky_sfc_sw_dwn_w_m2").alias("daily_insolation_nasa_wh_m2"),
        F.avg("air_temp_c").alias("avg_air_temp_nasa_c")
    )
    gold_weather_daily = gold_nsrdb_daily.join(
        gold_nasa_daily,
        on=["weather_location_key", "calendar_date", "date_key"],
        how="outer"
    ).withColumn("source_lineage", F.lit("MULTI_SOURCE (NSRDB + NASA_POWER)"))

    gold_weather_daily_path = f"{gold_prefix}fact_weather_daily/"
    gold_weather_daily.write.format("delta").mode("overwrite").save(gold_weather_daily_path)

    # 3D. EIA Monthly Fact (State-level Macro Benchmark - Exactly 4 states x 24 months = 96 rows)
    eia_silver_df = spark.read.format("delta").load(eia_silver_path)
    gold_eia_monthly = eia_silver_df.groupBy("state", "year", "month").agg(
        F.sum("generation_mwh").alias("state_generation_mwh"),
        F.count("*").alias("record_count")
    )
    gold_eia_monthly_path = f"{gold_prefix}fact_eia_monthly/"
    gold_eia_monthly.write.format("delta").mode("overwrite").save(gold_eia_monthly_path)

    # 3E. Canonical Cross-Source Spatial Join
    plant_with_bridge = gold_plant_daily.join(
        F.broadcast(df_canonical_bridge),
        on="site_id",
        how="left"
    )

    gold_fleet_performance = plant_with_bridge.join(
        gold_weather_daily,
        on=["weather_location_key", "calendar_date", "date_key"],
        how="inner"
    ).select(
        plant_with_bridge["site_id"],
        plant_with_bridge["site_name"],
        plant_with_bridge["calendar_date"],
        plant_with_bridge["date_key"],
        plant_with_bridge["weather_location_key"],
        plant_with_bridge["city"],
        plant_with_bridge["state"],
        plant_with_bridge["capacity_kw"],
        plant_with_bridge["daily_generation_kwh"],
        plant_with_bridge["peak_power_kw"],
        plant_with_bridge["avg_poa_irradiance"],
        gold_weather_daily["daily_insolation_nsrdb_wh_m2"],
        gold_weather_daily["daily_insolation_nasa_wh_m2"],
        gold_weather_daily["avg_ghi_w_m2"],
        # Solar domain rule: Real PR requires on-site POA sensor.
        # For Site 2105 (Maui), has_poa is False -> real PR is strictly NULL!
        F.when(
            plant_with_bridge["has_poa"] & (plant_with_bridge["avg_poa_irradiance"].isNotNull()) & (plant_with_bridge["avg_poa_irradiance"] > 0),
            F.round(plant_with_bridge["daily_generation_kwh"] / (plant_with_bridge["avg_poa_irradiance"] * plant_with_bridge["capacity_kw"] * 0.024), 4)
        ).otherwise(F.lit(None).cast(DoubleType())).alias("actual_performance_ratio"),
        # Separate synthetic proxy metric for regional weather comparison
        F.when(
            gold_weather_daily["daily_insolation_nsrdb_wh_m2"] > 0,
            F.round(plant_with_bridge["daily_generation_kwh"] / (gold_weather_daily["daily_insolation_nsrdb_wh_m2"] * 0.1), 4)
        ).otherwise(F.lit(0.0)).alias("synthetic_weather_ratio_proxy"),
        F.lit(benchmark_run_id).alias("benchmark_run_id")
    )
    gold_fleet_perf_path = f"{gold_prefix}fact_fleet_performance/"
    gold_fleet_performance.write.format("delta").mode("overwrite").save(gold_fleet_perf_path)

    p3_duration = time.time() - p3_start
    plant_count = gold_plant_daily.count()
    weather_daily_count = gold_weather_daily.count()
    weather_hourly_count = gold_weather_hourly.count()
    eia_count = gold_eia_monthly.count()
    fleet_count = gold_fleet_performance.count()

    metrics["phases"]["phase3_gold"] = {
        "duration_sec": round(p3_duration, 2),
        "gold_plant_daily_count": plant_count,
        "gold_weather_hourly_count": weather_hourly_count,
        "gold_weather_daily_count": weather_daily_count,
        "gold_eia_monthly_count": eia_count,
        "gold_fleet_performance_count": fleet_count,
    }
    logger.info(f"Phase 3 Gold completed in {p3_duration:.2f}s")

    # =========================================================================
    # PHASE 4: DATA QUALITY & SENSOR INVARIANTS
    # =========================================================================
    p4_start = time.time()

    dc_violations = gold_plant_daily.filter(F.col("non_null_dc_count") > 0).count()
    neg_gen_violations = gold_plant_daily.filter(F.col("daily_generation_kwh") < 0.0).count()
    ghi_violations = nsrdb_silver_df.filter(F.col("ghi_w_m2") < 0.0).count()
    sentinel_violations = nasa_silver_df.filter(F.col("allsky_sfc_sw_dwn_w_m2") == -999.0).count()
    maui_pr_non_null = gold_fleet_performance.filter(
        (F.col("site_id") == "2105") & (F.col("actual_performance_ratio").isNotNull())
    ).count()
    spatial_join_pass = (fleet_count > 0) and (fleet_count == plant_count)

    dq_pass = (
        dc_violations == 0 and
        neg_gen_violations == 0 and
        ghi_violations == 0 and
        sentinel_violations == 0 and
        maui_pr_non_null == 0 and
        spatial_join_pass
    )

    p4_duration = time.time() - p4_start
    metrics["phases"]["phase4_dq"] = {
        "duration_sec": round(p4_duration, 2),
        "dc_violations": dc_violations,
        "neg_gen_violations": neg_gen_violations,
        "ghi_violations": ghi_violations,
        "sentinel_violations": sentinel_violations,
        "maui_pr_non_null_violations": maui_pr_non_null,
        "spatial_join_rows": fleet_count,
        "plant_rows": plant_count,
        "spatial_join_complete": spatial_join_pass,
        "dq_status": "PASS" if dq_pass else "FAIL"
    }

    total_duration_sec = time.time() - start_timestamp
    total_runtime_min = round(total_duration_sec / 60.0, 2)
    worker_count = 5 if target_gb >= 10.0 else 2
    actual_compute_cost = round(worker_count * (total_duration_sec / 3600.0) * 0.44, 4)

    metrics["total_runtime_sec"] = round(total_duration_sec, 2)
    metrics["total_runtime_min"] = total_runtime_min
    metrics["actual_compute_cost"] = actual_compute_cost
    metrics["status"] = "SUCCESS" if dq_pass else "FAILED_DQ"
    metrics["end_time"] = datetime.now(timezone.utc).isoformat()

    logger.info(f"STAGE 1 DENSE BENCHMARK COMPLETED: Runtime={total_runtime_min}m, Cost=${actual_compute_cost:.4f}, DQ={dq_pass}")

except Exception as e:
    logger.error(f"STAGE 1 DENSE BENCHMARK FAILED: {str(e)}", exc_info=True)
    metrics["status"] = "ERROR"
    metrics["error_message"] = str(e)
    metrics["total_runtime_sec"] = round(time.time() - start_timestamp, 2)
    worker_count = 5 if target_gb >= 10.0 else 2
    metrics["actual_compute_cost"] = round(worker_count * ((time.time() - start_timestamp) / 3600.0) * 0.44, 4)
    raise e

finally:
    metrics_json = json.dumps(metrics, indent=2)
    metrics_df = spark.createDataFrame([(benchmark_run_id, metrics_json)], ["run_id", "metrics_payload"])
    metrics_df.write.mode("overwrite").json(f"{output_prefix}metrics_payload/")
    logger.info(f"Execution metrics payload written to {output_prefix}")
    job.commit()
