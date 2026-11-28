"""
AWS Glue 4.0 Job — Stage 2 Isolated 100 GB Benchmark Job (Physical S3 Bytes Materialization & Consumption)
Enterprise Solar Fleet Data Platform

Workload Target: >= 100,000,000,000 Actual Physical S3 Bytes
Hardware Allocation: 20 Workers (G.1X, 20 DPUs) / 400 Shuffle Partitions
Storage Architecture: Isolated Amazon S3 Prefix `scale-tests/run_<run_id>/`

Key Requirements:
1. Physical Byte Materialization:
   - Generates and writes raw multi-source CSV files to S3 input prefix.
   - Audits every S3 object's ContentLength via boto3 S3 API.
   - Enforces the hard verification gate: sum(ContentLength) >= 100,000,000,000 bytes.
   - Generates an authoritative source manifest (s3_source_manifest.json) recording key, source, bytes, ETag.

2. Full Dataset Ingestion & Processing:
   - Reads 100 GB of raw CSV files directly from S3.
   - Bronze: Ingests raw multi-source data into Delta Lake with synthetic lineage metadata.
   - Silver: Normalizes timestamps, units, and identifiers; repartitions into exactly 24 monthly partitions.
   - Gold: Aggregates daily plant metrics, dual-source weather hourly/daily, and EIA 96-row matrix.
   - Quality: Enforces all solar domain rules (Maui Site 2105 PR is NULL, DC power is NULL).

3. Multi-Source Physical Distribution:
   - PVDAQ (70%): ~70,000,000,000 bytes
   - NSRDB (20%): ~20,000,000,000 bytes
   - NASA POWER (8%): ~8,000,000,000 bytes
   - EIA (2%): ~2,000,000,000 bytes

4. Strict Isolation:
   - Tagged with is_synthetic = True, benchmark_run_id.
   - Confined to s3://<bucket>/scale-tests/run_<run_id>/.
   - Zero modification to canonical DEV baseline or Redshift serving tables.
"""

import sys
import os
import time
import json
import logging
from datetime import datetime, timezone
import boto3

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
logger = logging.getLogger("BenchmarkStage2_100GB")

# 1. Parse Glue Arguments
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "benchmark_run_id",
        "data_lake_bucket",
        "environment",
    ]
)

job_name = args["JOB_NAME"]
benchmark_run_id = args["benchmark_run_id"]
bucket = args["data_lake_bucket"]
env = args.get("environment", "dev")

logger.info(f"INIT STAGE 2 100 GB BENCHMARK: Job={job_name}, RunID={benchmark_run_id}, Bucket={bucket}")

# 2. Initialize Spark with Delta Lake & AQE
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(job_name, args)

# Spark Performance Tuning for 100 GB Workload
spark.conf.set("spark.sql.shuffle.partitions", "400")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")

start_timestamp = time.time()
s3_client = boto3.client("s3")

# 3. Isolated S3 Prefixes
base_prefix = f"s3://{bucket}/scale-tests/run_{benchmark_run_id}/"
input_prefix = f"{base_prefix}input/"
input_s3_key_prefix = f"scale-tests/run_{benchmark_run_id}/input/"
bronze_prefix = f"{base_prefix}bronze/"
silver_prefix = f"{base_prefix}silver/"
gold_prefix = f"{base_prefix}gold/"
output_prefix = f"{base_prefix}output/"
manifest_prefix = f"{base_prefix}manifests/"

logger.info(f"Target isolated prefix: {base_prefix}")

# Dense 100-Site Fleet Registry Bridge (Deterministic Regional Mapping)
site_registry_data = [
    {"site_id": "10", "site_name": "NREL RSF Rooftop", "capacity_kw": 100.0, "weather_location_key": 1, "city": "Golden", "state": "CO", "has_poa": True},
    {"site_id": "1202", "site_name": "Denver Solar Canopy", "capacity_kw": 250.0, "weather_location_key": 2, "city": "Denver", "state": "CO", "has_poa": True},
    {"site_id": "1275", "site_name": "Phoenix Solar Array", "capacity_kw": 500.0, "weather_location_key": 3, "city": "Phoenix", "state": "AZ", "has_poa": True},
    {"site_id": "2105", "site_name": "Maui Ocean Center PV", "capacity_kw": 110.0, "weather_location_key": 4, "city": "Maui", "state": "HI", "has_poa": False},
]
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
        "has_poa": (loc_key != 4),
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

metrics = {
    "stage": 2,
    "benchmark_run_id": benchmark_run_id,
    "target": "100_GB_PHYSICAL_BYTES",
    "target_threshold_bytes": 100_000_000_000,
    "start_time": datetime.now(timezone.utc).isoformat(),
    "phases": {},
}

try:
    # =========================================================================
    # PHASE 1: PHYSICAL 100 GB INPUT DATA MATERIALIZATION TO S3
    # =========================================================================
    p1_start = time.time()

    # Dense 2-year calendar parameters (731 days = 70,176 intervals)
    TOTAL_15MIN_INTERVALS = 70176
    TOTAL_HOURLY_INTERVALS = 17544

    # Target row counts calibrated to produce >= 105,000,000,000 uncompressed CSV bytes
    # Measured empirical CSV row length is ~125.03 bytes:
    # 850,000,000 total rows * ~125.03 B = ~106,275,000,000 physical bytes (guaranteed >= 100 GB)
    TOTAL_GEN_ROWS = 850_000_000
    pvdaq_rows = int(TOTAL_GEN_ROWS * 0.70)   # 595,000,000 rows (~74.4 GB)
    nsrdb_rows = int(TOTAL_GEN_ROWS * 0.20)   # 170,000,000 rows (~21.3 GB)
    nasa_rows = int(TOTAL_GEN_ROWS * 0.08)    #  68,000,000 rows (~8.5 GB)
    eia_rows = TOTAL_GEN_ROWS - (pvdaq_rows + nsrdb_rows + nasa_rows) # 17,000,000 rows (~2.1 GB)

    logger.info(f"Phase 1: Materializing 100 GB Physical Multi-Source Dataset: "
                f"PVDAQ={pvdaq_rows:,}, NSRDB={nsrdb_rows:,}, NASA={nasa_rows:,}, EIA={eia_rows:,}")

    # 1A. Materialize Raw PVDAQ CSV Files
    logger.info("Materializing PVDAQ Raw CSV files to S3...")
    df_pvdaq_gen = spark.range(0, pvdaq_rows, 1, numPartitions=140).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit("true").alias("is_synthetic"),
        F.when(F.col("id") % 100 == 0, F.lit("10"))
         .when(F.col("id") % 100 == 1, F.lit("1202"))
         .when(F.col("id") % 100 == 2, F.lit("1275"))
         .when(F.col("id") % 100 == 3, F.lit("2105"))
         .otherwise(F.concat(F.lit("SYN_SITE_"), F.format_string("%04d", (F.col("id") % 100) + 1))).alias("site_id"),
        F.concat(F.lit("INV_"), F.format_string("%04d", (F.col("id") % 100) + 1), F.lit("_"), F.format_string("%04d", (F.col("id") / 1000).cast("int") % 50)).alias("equipment_id"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 15 MINUTES") * (F.col("id") % TOTAL_15MIN_INTERVALS)).alias("raw_timestamp"),
        F.when(
            (F.col("id") % 96 >= 24) & (F.col("id") % 96 <= 72),
            F.round(F.sin((F.col("id") % 96 - 24) * 3.14159 / 48.0) * 100.0 + F.rand(42) * 5.0, 3)
        ).otherwise(F.lit(0.0)).alias("raw_ac_power"),
        F.lit(None).cast(StringType()).alias("raw_dc_power"),
        F.when(F.col("id") % 4 == 3, F.lit(None).cast(StringType()))
         .when(
            (F.col("id") % 96 >= 24) & (F.col("id") % 96 <= 72),
            F.round(F.sin((F.col("id") % 96 - 24) * 3.14159 / 48.0) * 1000.0 + F.rand(43) * 20.0, 2).cast(StringType())
         ).otherwise(F.lit("0.0")).alias("raw_poa_irradiance"),
        F.when(F.col("id") % 4 == 3, F.lit(None).cast(StringType()))
         .otherwise(F.round(F.lit(20.0) + F.rand(44) * 15.0, 2).cast(StringType())).alias("raw_ambient_temp"),
        F.when(F.col("id") % 4 == 3, F.lit(None).cast(StringType()))
         .otherwise(F.round(F.lit(25.0) + F.rand(45) * 25.0, 2).cast(StringType())).alias("raw_module_temp"),
        F.lit("SYNTHETIC_GENERATOR").alias("source_system")
    )
    pvdaq_raw_s3 = f"{input_prefix}pvdaq/"
    df_pvdaq_gen.write.format("csv").option("header", "true").mode("overwrite").save(pvdaq_raw_s3)
    logger.info("PVDAQ raw CSV files successfully written.")

    # 1B. Materialize Raw NSRDB CSV Files
    logger.info("Materializing NSRDB Raw CSV files to S3...")
    df_nsrdb_gen = spark.range(0, nsrdb_rows, 1, numPartitions=40).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit("true").alias("is_synthetic"),
        ((F.col("id") % 4) + 1).cast("int").alias("weather_location_key"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 1 HOUR") * ((F.col("id") / 4) % TOTAL_HOURLY_INTERVALS).cast("int")).alias("raw_timestamp"),
        F.when(
            (F.col("id") % 24 >= 6) & (F.col("id") % 24 <= 18),
            F.round(F.sin((F.col("id") % 24 - 6) * 3.14159 / 12.0) * 950.0 + F.rand(46) * 15.0, 2)
        ).otherwise(F.lit(0.0)).alias("ghi"),
        F.when(
            (F.col("id") % 24 >= 6) & (F.col("id") % 24 <= 18),
            F.round(F.sin((F.col("id") % 24 - 6) * 3.14159 / 12.0) * 850.0, 2)
        ).otherwise(F.lit(0.0)).alias("dni"),
        F.when(
            (F.col("id") % 24 >= 6) & (F.col("id") % 24 <= 18),
            F.round(F.sin((F.col("id") % 24 - 6) * 3.14159 / 12.0) * 150.0, 2)
        ).otherwise(F.lit(0.0)).alias("dhi"),
        F.round(F.lit(15.0) + F.rand(47) * 20.0, 2).alias("air_temperature"),
        F.round(F.lit(2.5) + F.rand(48) * 5.0, 2).alias("wind_speed"),
        F.round(F.lit(950.0) + F.rand(49) * 50.0, 2).alias("surface_pressure"),
        F.lit("nsrdb").alias("source_system")
    )
    nsrdb_raw_s3 = f"{input_prefix}nsrdb/"
    df_nsrdb_gen.write.format("csv").option("header", "true").mode("overwrite").save(nsrdb_raw_s3)
    logger.info("NSRDB raw CSV files successfully written.")

    # 1C. Materialize Raw NASA POWER CSV Files
    logger.info("Materializing NASA POWER Raw CSV files to S3...")
    df_nasa_gen = spark.range(0, nasa_rows, 1, numPartitions=20).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit("true").alias("is_synthetic"),
        ((F.col("id") % 4) + 1).cast("int").alias("weather_location_key"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 1 HOUR") * ((F.col("id") / 4) % TOTAL_HOURLY_INTERVALS).cast("int")).alias("raw_timestamp"),
        F.when(F.col("id") % 2500 == 0, F.lit(-999.0))
         .when(
            (F.col("id") % 24 >= 6) & (F.col("id") % 24 <= 18),
            F.round(F.sin((F.col("id") % 24 - 6) * 3.14159 / 12.0) * 920.0 + F.rand(50) * 10.0, 2)
         ).otherwise(F.lit(0.0)).alias("allsky_sfc_sw_dwn"),
        F.round(F.lit(14.0) + F.rand(51) * 18.0, 2).alias("t2m"),
        F.round(F.lit(2.0) + F.rand(52) * 4.0, 2).alias("ws2m"),
        F.round(F.lit(95.0) + F.rand(53) * 5.0, 2).alias("ps"),
        F.lit("nasa_power").alias("source_system")
    )
    nasa_raw_s3 = f"{input_prefix}nasa_power/"
    df_nasa_gen.write.format("csv").option("header", "true").mode("overwrite").save(nasa_raw_s3)
    logger.info("NASA POWER raw CSV files successfully written.")

    # 1D. Materialize Raw EIA CSV Files
    logger.info("Materializing EIA Raw CSV files to S3...")
    df_eia_gen = spark.range(0, eia_rows, 1, numPartitions=6).select(
        F.lit(benchmark_run_id).alias("benchmark_run_id"),
        F.lit("true").alias("is_synthetic"),
        F.when((F.col("id") % 24) < 12, F.concat(F.lit("2020-"), F.format_string("%02d", (F.col("id") % 24) + 1)))
         .otherwise(F.concat(F.lit("2021-"), F.format_string("%02d", (F.col("id") % 24) - 11))).alias("period"),
        F.when(((F.col("id") / 24) % 4).cast("int") == 0, F.lit("CO"))
         .when(((F.col("id") / 24) % 4).cast("int") == 1, F.lit("AZ"))
         .when(((F.col("id") / 24) % 4).cast("int") == 2, F.lit("HI"))
         .otherwise(F.lit("CA")).alias("state"),
        F.lit("SUN").alias("fueltypeid"),
        F.round(F.lit(250.0) + F.rand(54) * 100.0, 2).alias("generation"),
        F.lit("thousand megawatthours").alias("units"),
        F.lit("eia").alias("source_system")
    )
    eia_raw_s3 = f"{input_prefix}eia/"
    df_eia_gen.write.format("csv").option("header", "true").mode("overwrite").save(eia_raw_s3)
    logger.info("EIA raw CSV files successfully written.")

    p1_duration = time.time() - p1_start
    logger.info(f"Phase 1 CSV materialization completed in {p1_duration:.2f}s")

    # =========================================================================
    # PHASE 1.5: S3 PHYSICAL BYTE AUDIT & MANIFEST GENERATION
    # =========================================================================
    logger.info("Auditing physical S3 bytes via boto3 S3 API...")
    manifest_entries = []
    source_byte_counts = {"pvdaq": 0, "nsrdb": 0, "nasa_power": 0, "eia": 0}
    source_file_counts = {"pvdaq": 0, "nsrdb": 0, "nasa_power": 0, "eia": 0}

    paginator = s3_client.get_paginator("list_objects_v2")
    page_iterator = paginator.paginate(Bucket=bucket, Prefix=input_s3_key_prefix)

    total_physical_input_bytes = 0
    total_input_files = 0

    for page in page_iterator:
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".csv"):
                size = obj["Size"]
                etag = obj["ETag"].strip('"')
                total_physical_input_bytes += size
                total_input_files += 1

                # Determine source
                src = "unknown"
                for s in ["pvdaq", "nsrdb", "nasa_power", "eia"]:
                    if f"/input/{s}/" in key:
                        src = s
                        break

                if src in source_byte_counts:
                    source_byte_counts[src] += size
                    source_file_counts[src] += 1

                manifest_entries.append({
                    "s3_key": key,
                    "source": src,
                    "size_bytes": size,
                    "etag": etag,
                })

    logger.info(f"PHYSICAL S3 AUDIT: Found {total_input_files} input CSV files. "
                f"Total Physical Input Volume: {total_physical_input_bytes:,} bytes "
                f"({total_physical_input_bytes / (1024**3):.2f} GiB / {total_physical_input_bytes / 1e9:.2f} GB)")

    threshold_met = (total_physical_input_bytes >= 100_000_000_000)
    manifest_data = {
        "benchmark_run_id": benchmark_run_id,
        "audit_timestamp": datetime.now(timezone.utc).isoformat(),
        "total_physical_input_bytes": total_physical_input_bytes,
        "total_physical_input_gb": round(total_physical_input_bytes / 1e9, 3),
        "total_physical_input_gib": round(total_physical_input_bytes / (1024**3), 3),
        "target_threshold_bytes": 100_000_000_000,
        "threshold_met": threshold_met,
        "total_input_files": total_input_files,
        "source_summary": {
            s: {
                "bytes": source_byte_counts[s],
                "gb": round(source_byte_counts[s] / 1e9, 3),
                "file_count": source_file_counts[s],
                "percentage": round((source_byte_counts[s] / max(1, total_physical_input_bytes)) * 100.0, 2)
            } for s in source_byte_counts
        },
        "files": manifest_entries,
    }

    # Write authoritative manifest to S3
    manifest_key = f"scale-tests/run_{benchmark_run_id}/manifests/s3_source_manifest.json"
    s3_client.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=json.dumps(manifest_data, indent=2),
        ContentType="application/json"
    )
    logger.info(f"S3 Source Manifest saved to s3://{bucket}/{manifest_key}")

    if not threshold_met:
        raise ValueError(
            f"CRITICAL GATE FAILED: Physical S3 input volume ({total_physical_input_bytes:,} bytes) "
            f"is below the mandatory 100,000,000,000 byte threshold!"
        )

    metrics["phases"]["phase1_materialization"] = {
        "duration_sec": round(p1_duration, 2),
        "total_physical_input_bytes": total_physical_input_bytes,
        "total_input_files": total_input_files,
        "source_byte_counts": source_byte_counts,
        "manifest_s3_uri": f"s3://{bucket}/{manifest_key}",
        "threshold_met": threshold_met,
    }

    # =========================================================================
    # PHASE 2: BRONZE CONSUMPTION & DELTA INGESTION
    # =========================================================================
    p2_start = time.time()
    logger.info("Phase 2: Consuming raw CSV files from S3 into Bronze Delta Lake...")

    # 2A. Ingest PVDAQ CSV
    df_pvdaq_in = spark.read.format("csv").option("header", "true").load(pvdaq_raw_s3)
    pvdaq_in_count = df_pvdaq_in.count()
    pvdaq_bronze_path = f"{bronze_prefix}pvdaq/"
    df_pvdaq_in.write.format("delta").mode("overwrite").save(pvdaq_bronze_path)

    # 2B. Ingest NSRDB CSV
    df_nsrdb_in = spark.read.format("csv").option("header", "true").load(nsrdb_raw_s3)
    nsrdb_in_count = df_nsrdb_in.count()
    nsrdb_bronze_path = f"{bronze_prefix}nsrdb/"
    df_nsrdb_in.write.format("delta").mode("overwrite").save(nsrdb_bronze_path)

    # 2C. Ingest NASA POWER CSV
    df_nasa_in = spark.read.format("csv").option("header", "true").load(nasa_raw_s3)
    nasa_in_count = df_nasa_in.count()
    nasa_bronze_path = f"{bronze_prefix}nasa_power/"
    df_nasa_in.write.format("delta").mode("overwrite").save(nasa_bronze_path)

    # 2D. Ingest EIA CSV
    df_eia_in = spark.read.format("csv").option("header", "true").load(eia_raw_s3)
    eia_in_count = df_eia_in.count()
    eia_bronze_path = f"{bronze_prefix}eia/"
    df_eia_in.write.format("delta").mode("overwrite").save(eia_bronze_path)

    total_records_read = pvdaq_in_count + nsrdb_in_count + nasa_in_count + eia_in_count
    p2_duration = time.time() - p2_start
    metrics["phases"]["phase2_bronze_ingestion"] = {
        "duration_sec": round(p2_duration, 2),
        "total_records_read": total_records_read,
        "pvdaq_records_read": pvdaq_in_count,
        "nsrdb_records_read": nsrdb_in_count,
        "nasa_records_read": nasa_in_count,
        "eia_records_read": eia_in_count,
    }
    logger.info(f"Phase 2 Bronze Ingestion completed: {total_records_read:,} records read in {p2_duration:.2f}s")

    # =========================================================================
    # PHASE 3: SILVER STANDARDIZATION & 24 MONTHLY PARTITIONS
    # =========================================================================
    p3_start = time.time()
    logger.info("Phase 3: Standardizing and partitioning into 24 monthly partitions...")

    # 3A. Standardize PVDAQ
    pvdaq_b = spark.read.format("delta").load(pvdaq_bronze_path)
    pvdaq_silver = pvdaq_b.withColumn(
        "event_timestamp_utc", F.to_timestamp("raw_timestamp")
    ).withColumn(
        "year", F.year(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "month", F.month(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "date_key", F.date_format(F.to_timestamp("raw_timestamp"), "yyyyMMdd").cast("int")
    ).withColumn(
        "calendar_date", F.to_date(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "ac_power_kw", F.col("raw_ac_power").cast(DoubleType())
    ).withColumn(
        "dc_power_kw", F.col("raw_dc_power").cast(DoubleType())
    ).withColumn(
        "interval_duration_hours", F.lit(0.25)
    ).withColumn(
        "energy_kwh", F.round(F.col("raw_ac_power").cast(DoubleType()) * 0.25, 4)
    ).withColumn(
        "poa_irradiance_w_m2", F.col("raw_poa_irradiance").cast(DoubleType())
    ).withColumn(
        "ambient_temp_c", F.col("raw_ambient_temp").cast(DoubleType())
    ).withColumn(
        "module_temp_c", F.col("raw_module_temp").cast(DoubleType())
    ).withColumn(
        "is_daytime", F.when(F.col("raw_ac_power").cast(DoubleType()) > 0.05, F.lit(True)).otherwise(F.lit(False))
    ).withColumn(
        "data_quality_flag",
        F.when(F.col("site_id") == "2105", F.lit("UNMONITORED_POA_DC_MAUI")).otherwise(F.lit("VALID"))
    )

    pvdaq_silver_path = f"{silver_prefix}pvdaq/"
    pvdaq_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(pvdaq_silver_path)

    # 3B. Standardize NSRDB
    nsrdb_b = spark.read.format("delta").load(nsrdb_bronze_path)
    nsrdb_silver = nsrdb_b.withColumn(
        "event_timestamp_utc", F.to_timestamp("raw_timestamp")
    ).withColumn(
        "year", F.year(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "month", F.month(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "date_key", F.date_format(F.to_timestamp("raw_timestamp"), "yyyyMMdd").cast("int")
    ).withColumn(
        "calendar_date", F.to_date(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "weather_location_key", F.col("weather_location_key").cast(IntegerType())
    ).withColumn(
        "ghi_w_m2", F.greatest(F.lit(0.0), F.col("ghi").cast(DoubleType()))
    ).withColumn(
        "dni_w_m2", F.greatest(F.lit(0.0), F.col("dni").cast(DoubleType()))
    ).withColumn(
        "dhi_w_m2", F.greatest(F.lit(0.0), F.col("dhi").cast(DoubleType()))
    ).withColumn(
        "air_temp_c", F.col("air_temperature").cast(DoubleType())
    ).withColumn(
        "wind_speed_m_s", F.col("wind_speed").cast(DoubleType())
    ).withColumn(
        "surface_pressure_hpa", F.col("surface_pressure").cast(DoubleType())
    )

    nsrdb_silver_path = f"{silver_prefix}nsrdb/"
    nsrdb_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(nsrdb_silver_path)

    # 3C. Standardize NASA POWER
    nasa_b = spark.read.format("delta").load(nasa_bronze_path)
    nasa_silver = nasa_b.withColumn(
        "event_timestamp_utc", F.to_timestamp("raw_timestamp")
    ).withColumn(
        "year", F.year(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "month", F.month(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "date_key", F.date_format(F.to_timestamp("raw_timestamp"), "yyyyMMdd").cast("int")
    ).withColumn(
        "calendar_date", F.to_date(F.to_timestamp("raw_timestamp"))
    ).withColumn(
        "weather_location_key", F.col("weather_location_key").cast(IntegerType())
    ).withColumn(
        "allsky_sfc_sw_dwn_w_m2",
        F.when(F.col("allsky_sfc_sw_dwn").cast(DoubleType()) < 0.0, F.lit(None).cast(DoubleType()))
         .otherwise(F.col("allsky_sfc_sw_dwn").cast(DoubleType()))
    ).withColumn(
        "air_temp_c", F.col("t2m").cast(DoubleType())
    ).withColumn(
        "wind_speed_m_s", F.col("ws2m").cast(DoubleType())
    ).withColumn(
        "surface_pressure_hpa", (F.col("ps").cast(DoubleType()) * 10.0)
    )

    nasa_silver_path = f"{silver_prefix}nasa_power/"
    nasa_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(nasa_silver_path)

    # 3D. Standardize EIA
    eia_b = spark.read.format("delta").load(eia_bronze_path)
    eia_silver = eia_b.withColumn(
        "year", F.substring(F.col("period"), 1, 4).cast(IntegerType())
    ).withColumn(
        "month", F.substring(F.col("period"), 6, 2).cast(IntegerType())
    ).withColumn(
        "generation_mwh", (F.col("generation").cast(DoubleType()) * 1000.0)
    )

    eia_silver_path = f"{silver_prefix}eia/"
    eia_silver.repartition("year", "month") \
        .write.format("delta") \
        .partitionBy("year", "month") \
        .mode("overwrite") \
        .save(eia_silver_path)

    p3_duration = time.time() - p3_start
    metrics["phases"]["phase3_silver_standardization"] = {
        "duration_sec": round(p3_duration, 2),
        "silver_pvdaq_path": pvdaq_silver_path,
        "silver_nsrdb_path": nsrdb_silver_path,
        "silver_nasa_path": nasa_silver_path,
        "silver_eia_path": eia_silver_path,
    }
    logger.info(f"Phase 3 Silver standardization completed in {p3_duration:.2f}s")

    # =========================================================================
    # PHASE 4: GOLD FACTS & DUAL-SOURCE WEATHER INTEGRATION
    # =========================================================================
    p4_start = time.time()
    logger.info("Phase 4: Generating Gold dimensions and analytical facts...")

    pvdaq_silver_df = spark.read.format("delta").load(pvdaq_silver_path)
    nsrdb_silver_df = spark.read.format("delta").load(nsrdb_silver_path)
    nasa_silver_df = spark.read.format("delta").load(nasa_silver_path)
    eia_silver_df = spark.read.format("delta").load(eia_silver_path)

    # 4A. Plant Daily Fact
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

    # 4B. Dual-Source Weather Hourly Fact (NSRDB + NASA POWER)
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

    # 4C. Dual-Source Weather Daily Fact (Outer Join NSRDB + NASA POWER)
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

    # 4D. EIA Monthly Fact (4 States x 24 Months = 96 rows)
    gold_eia_monthly = eia_silver_df.groupBy("state", "year", "month").agg(
        F.sum("generation_mwh").alias("state_generation_mwh"),
        F.count("*").alias("record_count")
    )
    gold_eia_monthly_path = f"{gold_prefix}fact_eia_monthly/"
    gold_eia_monthly.write.format("delta").mode("overwrite").save(gold_eia_monthly_path)

    # 4E. Spatial Fleet Performance Fact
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
        # Invariant: PR is strictly NULL for Site 2105 (Maui)
        F.when(
            plant_with_bridge["has_poa"] & (plant_with_bridge["avg_poa_irradiance"].isNotNull()) & (plant_with_bridge["avg_poa_irradiance"] > 0),
            F.round(plant_with_bridge["daily_generation_kwh"] / (plant_with_bridge["avg_poa_irradiance"] * plant_with_bridge["capacity_kw"] * 0.024), 4)
        ).otherwise(F.lit(None).cast(DoubleType())).alias("actual_performance_ratio"),
        F.when(
            gold_weather_daily["daily_insolation_nsrdb_wh_m2"] > 0,
            F.round(plant_with_bridge["daily_generation_kwh"] / (gold_weather_daily["daily_insolation_nsrdb_wh_m2"] * 0.1), 4)
        ).otherwise(F.lit(0.0)).alias("synthetic_weather_ratio_proxy"),
        F.lit(benchmark_run_id).alias("benchmark_run_id")
    )
    gold_fleet_perf_path = f"{gold_prefix}fact_fleet_performance/"
    gold_fleet_performance.write.format("delta").mode("overwrite").save(gold_fleet_perf_path)

    p4_duration = time.time() - p4_start
    plant_count = gold_plant_daily.count()
    weather_daily_count = gold_weather_daily.count()
    weather_hourly_count = gold_weather_hourly.count()
    eia_count = gold_eia_monthly.count()
    fleet_count = gold_fleet_performance.count()

    metrics["phases"]["phase4_gold"] = {
        "duration_sec": round(p4_duration, 2),
        "gold_plant_daily_count": plant_count,
        "gold_weather_hourly_count": weather_hourly_count,
        "gold_weather_daily_count": weather_daily_count,
        "gold_eia_monthly_count": eia_count,
        "gold_fleet_performance_count": fleet_count,
    }
    logger.info(f"Phase 4 Gold completed in {p4_duration:.2f}s")

    # =========================================================================
    # PHASE 5: DATA QUALITY & DOMAIN INVARIANTS VALIDATION
    # =========================================================================
    p5_start = time.time()
    logger.info("Phase 5: Evaluating domain invariants and data quality...")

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

    p5_duration = time.time() - p5_start
    metrics["phases"]["phase5_dq"] = {
        "duration_sec": round(p5_duration, 2),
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

    # =========================================================================
    # PHASE 6: PHYSICAL OUTPUT STORAGE AUDIT & COMPRESSION RECONCILIATION
    # =========================================================================
    logger.info("Auditing physical output bytes across Bronze, Silver, Gold...")
    def get_prefix_bytes(s3_prefix_str):
        total_b = 0
        file_c = 0
        prefix_key = s3_prefix_str.replace(f"s3://{bucket}/", "")
        p_iterator = paginator.paginate(Bucket=bucket, Prefix=prefix_key)
        for p in p_iterator:
            for item in p.get("Contents", []):
                total_b += item["Size"]
                file_c += 1
        return total_b, file_c

    bronze_bytes, bronze_files = get_prefix_bytes(bronze_prefix)
    silver_bytes, silver_files = get_prefix_bytes(silver_prefix)
    gold_bytes, gold_files = get_prefix_bytes(gold_prefix)

    # Silver PVDAQ partition file analysis
    pvdaq_silver_prefix_key = pvdaq_silver_path.replace(f"s3://{bucket}/", "")
    pvdaq_files_info = []
    p_iter = paginator.paginate(Bucket=bucket, Prefix=pvdaq_silver_prefix_key)
    for p in p_iter:
        for item in p.get("Contents", []):
            if item["Key"].endswith(".parquet"):
                pvdaq_files_info.append(item["Size"])

    total_output_bytes = bronze_bytes + silver_bytes + gold_bytes
    compression_ratio = round(total_physical_input_bytes / max(1, silver_bytes), 2)

    metrics["storage_forensics"] = {
        "physical_s3_input_bytes": total_physical_input_bytes,
        "physical_s3_input_gb": round(total_physical_input_bytes / 1e9, 3),
        "bronze_stored_bytes": bronze_bytes,
        "bronze_stored_gb": round(bronze_bytes / 1e9, 3),
        "bronze_file_count": bronze_files,
        "silver_stored_bytes": silver_bytes,
        "silver_stored_gb": round(silver_bytes / 1e9, 3),
        "silver_file_count": silver_files,
        "silver_pvdaq_parquet_files": len(pvdaq_files_info),
        "silver_pvdaq_avg_file_size_mb": round((sum(pvdaq_files_info) / max(1, len(pvdaq_files_info))) / (1024**2), 2),
        "gold_stored_bytes": gold_bytes,
        "gold_stored_gb": round(gold_bytes / 1e9, 3),
        "gold_file_count": gold_files,
        "total_output_bytes": total_output_bytes,
        "compression_ratio_input_to_silver": compression_ratio,
    }

    total_duration_sec = time.time() - start_timestamp
    total_runtime_min = round(total_duration_sec / 60.0, 2)
    worker_count = 20
    actual_compute_cost = round(worker_count * (total_duration_sec / 3600.0) * 0.44, 4)

    metrics["total_runtime_sec"] = round(total_duration_sec, 2)
    metrics["total_runtime_min"] = total_runtime_min
    metrics["worker_count"] = worker_count
    metrics["actual_compute_cost"] = actual_compute_cost
    metrics["status"] = "SUCCESS" if (dq_pass and threshold_met) else "FAILED"
    metrics["end_time"] = datetime.now(timezone.utc).isoformat()

    logger.info(f"STAGE 2 100 GB BENCHMARK COMPLETE: "
                f"InputBytes={total_physical_input_bytes:,}, Runtime={total_runtime_min}m, "
                f"Cost=${actual_compute_cost:.4f}, DQ={dq_pass}, ThresholdMet={threshold_met}")

except Exception as e:
    logger.error(f"STAGE 2 100 GB BENCHMARK FAILED: {str(e)}", exc_info=True)
    metrics["status"] = "ERROR"
    metrics["error_message"] = str(e)
    metrics["total_runtime_sec"] = round(time.time() - start_timestamp, 2)
    metrics["actual_compute_cost"] = round(20 * ((time.time() - start_timestamp) / 3600.0) * 0.44, 4)
    raise e

finally:
    metrics_json = json.dumps(metrics, indent=2)
    metrics_df = spark.createDataFrame([(benchmark_run_id, metrics_json)], ["run_id", "metrics_payload"])
    metrics_df.write.mode("overwrite").json(f"{output_prefix}metrics_payload/")
    logger.info(f"Execution metrics payload written to {output_prefix}")
    job.commit()
