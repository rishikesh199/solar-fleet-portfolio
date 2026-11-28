"""Gold layer fact tables: fact_generation_interval and fact_weather_hourly."""
import logging
import sys
import uuid
from typing import Any, Dict, Optional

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
    F = Window = SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    HAS_PYSPARK = False

import boto3
from glue.utils.audit import AuditLogger
from glue.utils.locations import CANONICAL_WEATHER_LOCATIONS
from glue.utils.s3_utils import generate_redshift_manifest

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def resolve_weather_publish_dataframe(
    spark: Any,
    weather_delta_path: str,
    batch_weather_df: Any,
    incremental_merged: bool,
) -> Any:
    """Return the complete fact_weather_hourly dataset for published Parquet export.

    Incremental runs filter batch_weather_df to the lookback window before Delta MERGE;
    reloading the merged Delta table preserves a complete published snapshot at latest/data/.
    """
    if incremental_merged:
        logger.info(
            f"Reloading full merged Delta snapshot from {weather_delta_path} "
            "before exporting gold/published/fact_weather_hourly/."
        )
        return spark.read.format("delta").load(weather_delta_path)
    return batch_weather_df


def align_generation_to_target_date_keys(
    fact_gen: Any,
    lookback_win: Optional[Dict[str, Any]],
    f_module: Any = None,
) -> Any:
    """Filter fact_generation_interval MERGE source rows strictly to lookback_win target_date_keys.

    Silver PVDAQ reads are bounded in UTC, whereas fact_generation_interval is partitioned by local
    site solar date_key (e.g. Pacific/Honolulu = UTC-10). Filtering source rows before Delta MERGE
    ensures out-of-window prior-day UTC intervals cannot miss the target.date_key partition predicate
    and trigger duplicate inserts via whenNotMatchedInsertAll().

    Limitation: A UTC window [D-1 00:00Z, D+1 00:00Z) covers 100% of local HST day D-1
    (D-1 10:00Z..D 09:59Z) plus only 00:00..13:59 HST of local day D; it is not a full 2-local-day refresh.
    """
    if not lookback_win or not lookback_win.get("target_date_keys"):
        return fact_gen
    f_ref = f_module if f_module is not None else F
    target_keys = sorted({int(dk) for dk in lookback_win["target_date_keys"]})
    return fact_gen.filter(f_ref.col("date_key").isin(target_keys))


def main():
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for Glue job execution.")

    import boto3

    args = getResolvedOptions(
        sys.argv,
        ['JOB_NAME', 'environment', 'run_date', 'data_lake_bucket']
    )

    # Optional table_target, execution_mode, and lookback_days
    table_target = "all"
    execution_mode = "standard"
    lookback_days = 0
    for i, arg in enumerate(sys.argv):
        if arg in ("--table_target", "-table_target") and i + 1 < len(sys.argv):
            table_target = sys.argv[i + 1].strip().lower()
        if arg in ("--execution_mode", "-execution_mode") and i + 1 < len(sys.argv):
            execution_mode = sys.argv[i + 1].strip().lower()
        if arg in ("--lookback_days", "-lookback_days") and i + 1 < len(sys.argv):
            lookback_days = int(sys.argv[i + 1])
    if execution_mode == "incremental" and lookback_days == 0:
        lookback_days = 14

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
    lookback_win = (
        compute_lookback_window(args['run_date'], lookback_days=lookback_days, boundary_pad_days=0)
        if lookback_days > 0
        else None
    )

    bucket = args['data_lake_bucket']
    environment = args['environment']
    silver_path = f"s3://{bucket}/silver/enriched/"
    gold_facts_path = f"s3://{bucket}/gold/facts/"
    gold_dim_path = f"s3://{bucket}/gold/dimensions/"
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Gold Generation for {args['run_date']}, table_target: {table_target}, execution_mode: {execution_mode}, lookback_days: {lookback_days}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system="gold_transform",
        dataset="gold_generation_facts",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        df_silver = None
        if table_target in ("all", "generation_only"):
            try:
                df_silver = spark.read.format("delta").load(silver_path)
                audit.update_metrics(records_read=df_silver.count())
            except Exception as e:
                logger.warning(f"Silver enriched path empty or unreadable: {e}")

        # Helper to parse NASA POWER JSON
        def parse_nasa_geojson(json_text):
            if not json_text or not json_text.strip():
                return []
            import json
            try:
                data = json.loads(json_text)
            except Exception:
                return []
            params = data.get("properties", {}).get("parameter", {})
            if not params:
                return []
            ghi = params.get("ALLSKY_SFC_SW_DWN", {})
            clr = params.get("CLRSKY_SFC_SW_DWN", {})
            t2m = params.get("T2M", {})
            ws = params.get("WS2M", {})
            rh = params.get("RH2M", {})
            ps = params.get("PS", {})
            rows = []
            for k in sorted(ghi.keys()):
                dt_str = f"{k[:4]}-{k[4:6]}-{k[6:8]} {k[8:10]}:00:00"
                raw_g = ghi.get(k)
                g = float(raw_g) if raw_g is not None and float(raw_g) >= 0 and float(raw_g) not in (-999.0, -999, -99.0) else None
                raw_c = clr.get(k)
                c = float(raw_c) if raw_c is not None and float(raw_c) >= 0 and float(raw_c) not in (-999.0, -999, -99.0) else None
                raw_t = t2m.get(k)
                t = float(raw_t) if raw_t is not None and float(raw_t) > -60.0 and float(raw_t) not in (-999.0, -999, -99.0) else None
                raw_w = ws.get(k)
                w = float(raw_w) if raw_w is not None and float(raw_w) >= 0 and float(raw_w) not in (-999.0, -999, -99.0) else None
                raw_r = rh.get(k)
                r = float(raw_r) if raw_r is not None and 0 <= float(raw_r) <= 100 and float(raw_r) not in (-999.0, -999, -99.0) else None
                raw_p = ps.get(k)
                p = float(raw_p) * 10.0 if raw_p is not None and float(raw_p) > 30.0 and float(raw_p) not in (-999.0, -999, -99.0) else None
                rows.append({
                    "weather_location_key": 4,
                    "date_key": int(k[:8]),
                    "event_timestamp_utc": dt_str,
                    "source_system": "nasa_power",
                    "ghi_w_m2": g,
                    "dni_w_m2": None,
                    "dhi_w_m2": None,
                    "air_temp_c": t,
                    "wind_speed_m_s": w,
                    "relative_humidity_pct": r,
                    "surface_pressure_hpa": p,
                    "solar_zenith_deg": None,
                    "clearsky_ghi_w_m2": c
                })
            return rows

        # Load NASA weather from Silver layer with source coordinates preserved and sentinels nullified
        df_nasa_weather = None
        nasa_silver_path = f"s3://{bucket}/silver/nasa_power_hourly/"
        if DeltaTable.isDeltaTable(spark, nasa_silver_path):
            try:
                df_nasa_silver = spark.read.format("delta").load(nasa_silver_path)

                clean_ghi = F.when(
                    (F.col("allsky_sfc_sw_dwn_w_m2").isNull()) |
                    (F.col("allsky_sfc_sw_dwn_w_m2") < 0) |
                    (F.col("allsky_sfc_sw_dwn_w_m2") == -999.0) |
                    (F.col("allsky_sfc_sw_dwn_w_m2") == -99.0),
                    F.lit(None).cast("double")
                ).otherwise(F.col("allsky_sfc_sw_dwn_w_m2").cast("double"))

                clean_clr = F.when(
                    (F.col("clrsky_sfc_sw_dwn_w_m2").isNull()) |
                    (F.col("clrsky_sfc_sw_dwn_w_m2") < 0) |
                    (F.col("clrsky_sfc_sw_dwn_w_m2") == -999.0) |
                    (F.col("clrsky_sfc_sw_dwn_w_m2") == -99.0),
                    F.lit(None).cast("double")
                ).otherwise(F.col("clrsky_sfc_sw_dwn_w_m2").cast("double"))

                clean_temp = F.when(
                    (F.col("air_temp_c").isNull()) |
                    (F.col("air_temp_c") <= -90.0) |
                    (F.col("air_temp_c") == -999.0),
                    F.lit(None).cast("double")
                ).otherwise(F.col("air_temp_c").cast("double"))

                clean_wind = F.when(
                    (F.col("wind_speed_m_s").isNull()) |
                    (F.col("wind_speed_m_s") < 0) |
                    (F.col("wind_speed_m_s") == -999.0),
                    F.lit(None).cast("double")
                ).otherwise(F.col("wind_speed_m_s").cast("double"))

                clean_rh = F.when(
                    (F.col("relative_humidity_pct").isNull()) |
                    (F.col("relative_humidity_pct") < 0) |
                    (F.col("relative_humidity_pct") > 100) |
                    (F.col("relative_humidity_pct") == -999.0),
                    F.lit(None).cast("double")
                ).otherwise(F.col("relative_humidity_pct").cast("double"))

                clean_pressure = F.when(
                    (F.col("surface_pressure_hpa").isNull()) |
                    (F.col("surface_pressure_hpa") <= 0) |
                    (F.col("surface_pressure_hpa") <= -900.0),
                    F.lit(None).cast("double")
                ).otherwise(F.col("surface_pressure_hpa").cast("double"))

                df_nasa_weather = df_nasa_silver.select(
                    "latitude",
                    "longitude",
                    "event_timestamp_utc",
                    F.lit("nasa_power").alias("source_system"),
                    clean_ghi.alias("ghi_w_m2"),
                    F.lit(None).cast("double").alias("dni_w_m2"),
                    F.lit(None).cast("double").alias("dhi_w_m2"),
                    clean_temp.alias("air_temp_c"),
                    clean_wind.alias("wind_speed_m_s"),
                    clean_rh.alias("relative_humidity_pct"),
                    clean_pressure.alias("surface_pressure_hpa"),
                    F.lit(None).cast("double").alias("solar_zenith_deg"),
                    clean_clr.alias("clearsky_ghi_w_m2")
                )
                logger.info(f"Loaded {df_nasa_weather.count()} NASA weather records from silver layer: {nasa_silver_path}")
            except Exception as e:
                logger.warning(f"Could not load silver NASA weather: {e}")

        # Fallback to raw if silver table not yet populated
        if df_nasa_weather is None:
            try:
                import boto3
                s3_client = boto3.client("s3")
                nasa_key = "raw/nasa_power/year=2018/month=12/day=15/nasa_power_2105_20181215_20190103_utc.json"
                try:
                    obj = s3_client.get_object(Bucket=bucket, Key=nasa_key)
                except Exception:
                    nasa_key = "raw/nasa_power/year=2018/month=12/day=15/nasa_power_2105_20181215_20190103.json"
                    obj = s3_client.get_object(Bucket=bucket, Key=nasa_key)
                nasa_json = obj["Body"].read().decode("utf-8")
                nasa_rows = parse_nasa_geojson(nasa_json)
                if nasa_rows:
                    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
                    nasa_schema = StructType([
                        StructField("weather_location_key", IntegerType(), True),
                        StructField("date_key", IntegerType(), True),
                        StructField("event_timestamp_utc", StringType(), True),
                        StructField("source_system", StringType(), True),
                        StructField("ghi_w_m2", DoubleType(), True),
                        StructField("dni_w_m2", DoubleType(), True),
                        StructField("dhi_w_m2", DoubleType(), True),
                        StructField("air_temp_c", DoubleType(), True),
                        StructField("wind_speed_m_s", DoubleType(), True),
                        StructField("relative_humidity_pct", DoubleType(), True),
                        StructField("surface_pressure_hpa", DoubleType(), True),
                        StructField("solar_zenith_deg", DoubleType(), True),
                        StructField("clearsky_ghi_w_m2", DoubleType(), True),
                    ])
                    df_nasa_weather = spark.createDataFrame(nasa_rows, schema=nasa_schema) \
                        .withColumn("event_timestamp_utc", F.to_timestamp("event_timestamp_utc"))
                    logger.info(f"Loaded {df_nasa_weather.count()} NASA weather records from {nasa_key} fallback")
            except Exception as e:
                logger.warning(f"Could not load raw NASA weather fallback: {e}")

        # 1. Build fact_generation_interval
        if table_target in ("all", "generation_only"):
            df_pvdaq = None
            pv_silver_path = f"s3://{bucket}/silver/pv_measurements/"
            if DeltaTable.isDeltaTable(spark, pv_silver_path):
                logger.info(f"Reading PV data directly from primary {pv_silver_path}")
                df_pvdaq = spark.read.format("delta").load(pv_silver_path)
            elif df_silver is not None:
                df_pvdaq = df_silver.filter(F.col("source_system") == "pvdaq")

            if df_pvdaq is not None and lookback_win is not None:
                df_pvdaq = df_pvdaq.filter(
                    (F.col("event_timestamp_utc") >= F.to_timestamp(F.lit(lookback_win["target_start_utc"])))
                    & (F.col("event_timestamp_utc") < F.to_timestamp(F.lit(lookback_win["target_end_exclusive_utc"])))
                )

            if df_pvdaq is not None and df_pvdaq.count() > 0:
                # Exclude environmental and irradiance sensors from generation interval facts
                df_pvdaq = df_pvdaq.filter(
                    ~F.col("equipment_id").rlike(r"environment|irradiance")
                )

                # Normalize site_id and equipment_id for Maui Ocean Center (site 2105)
                df_pvdaq = df_pvdaq.withColumn(
                    "norm_site_id",
                    F.when((F.col("site_id").isNull()) | (F.lower(F.trim(F.col("site_id"))).isin("unknown", "-1")), F.lit("2105"))
                     .otherwise(F.lower(F.trim(F.col("site_id"))))
                ).withColumn(
                    "norm_equipment_id",
                    F.when((F.col("equipment_id").isNull()) | (F.lower(F.trim(F.col("equipment_id"))).isin("unknown", "unknown_inv01")), F.lit("2105_inv01"))
                     .when(F.lower(F.trim(F.col("equipment_id"))) == "2105_meter", F.lit("2105_meter_data"))
                     .otherwise(F.lower(F.trim(F.col("equipment_id"))))
                )

                # Lookup surrogate keys from dim_site and dim_equipment via size-checked conditional broadcast
                dim_site_path = f"{gold_dim_path}dim_site/"
                dim_equipment_path = f"{gold_dim_path}dim_equipment/"

                if DeltaTable.isDeltaTable(spark, dim_site_path):
                    df_dim_site = spark.read.format("delta").load(dim_site_path) \
                        .filter(F.col("is_current") == True) \
                        .select(F.col("site_id").cast("string").alias("dim_site_id"), F.col("site_key").cast("integer").alias("dim_site_key")) \
                        .dropDuplicates(["dim_site_id"])
                    df_dim_site_join, _, _ = conditional_broadcast(df_dim_site, F, label="dim_site")
                    df_pvdaq = df_pvdaq.join(
                        df_dim_site_join,
                        df_pvdaq.norm_site_id == df_dim_site_join.dim_site_id,
                        how="left"
                    )
                    site_key_expr = F.coalesce(F.col("dim_site_key"), F.lit(2105))
                else:
                    site_key_expr = F.lit(2105)

                if DeltaTable.isDeltaTable(spark, dim_equipment_path):
                    df_dim_equip = spark.read.format("delta").load(dim_equipment_path) \
                        .select(F.col("equipment_id").cast("string").alias("dim_equipment_id"), F.col("equipment_key").cast("integer").alias("dim_equipment_key")) \
                        .dropDuplicates(["dim_equipment_id"])
                    df_dim_equip_join, _, _ = conditional_broadcast(df_dim_equip, F, label="dim_equipment")
                    df_pvdaq = df_pvdaq.join(
                        df_dim_equip_join,
                        df_pvdaq.norm_equipment_id == df_dim_equip_join.dim_equipment_id,
                        how="left"
                    )
                    equip_key_expr = F.coalesce(F.col("dim_equipment_key"), F.lit(4))
                else:
                    equip_key_expr = F.lit(4)

                # Preserve missing sensor values as NULL; do not overwrite POA irradiance with GHI
                irr_expr = F.col("poa_irradiance_w_m2").cast("double") if "poa_irradiance_w_m2" in df_pvdaq.columns else (
                    F.col("irradiance_wm2").cast("double") if "irradiance_wm2" in df_pvdaq.columns else F.lit(None).cast("double")
                )
                ambient_expr = F.col("ambient_temp_c").cast("double") if "ambient_temp_c" in df_pvdaq.columns else (
                    F.col("temperature_c").cast("double") if "temperature_c" in df_pvdaq.columns else F.lit(None).cast("double")
                )

                ac_expr = F.col("ac_power_kw").cast("double") if "ac_power_kw" in df_pvdaq.columns else F.lit(0.0)
                dc_expr = F.col("dc_power_kw").cast("double") if "dc_power_kw" in df_pvdaq.columns else F.lit(None).cast("double")
                energy_expr = F.col("energy_kwh").cast("double") if "energy_kwh" in df_pvdaq.columns else F.lit(0.0)
                module_expr = F.col("module_temp_c").cast("double") if "module_temp_c" in df_pvdaq.columns else F.lit(None).cast("double")
                eff_expr = F.col("inverter_efficiency").cast("double") if "inverter_efficiency" in df_pvdaq.columns else F.lit(None).cast("double")

                # Calculate local solar calendar date for daily grouping
                local_ts = F.when(site_key_expr == 2105, F.from_utc_timestamp(F.col("event_timestamp_utc"), "Pacific/Honolulu")) \
                            .when(site_key_expr == 1275, F.from_utc_timestamp(F.col("event_timestamp_utc"), "America/Phoenix")) \
                            .otherwise(F.from_utc_timestamp(F.col("event_timestamp_utc"), "America/Denver"))
                date_key_expr = F.date_format(local_ts, "yyyyMMdd").cast("integer")

                fact_gen = df_pvdaq.select(
                    site_key_expr.alias("site_key"),
                    site_key_expr.alias("system_key"),
                    equip_key_expr.alias("equipment_key"),
                    date_key_expr.alias("date_key"),
                    "event_timestamp_utc",
                    ac_expr.alias("ac_power_kw"),
                    dc_expr.alias("dc_power_kw"),
                    energy_expr.alias("energy_kwh"),
                    irr_expr.alias("poa_irradiance"),
                    ambient_expr.alias("ambient_temp"),
                    module_expr.alias("module_temp"),
                    eff_expr.alias("inverter_efficiency")
                ).dropDuplicates(["site_key", "event_timestamp_utc", "equipment_key"])

                fact_gen = align_generation_to_target_date_keys(fact_gen, lookback_win)
                gen_path = f"{gold_facts_path}fact_generation_interval/"
                if lookback_win is not None and DeltaTable.isDeltaTable(spark, gen_path):
                    merge_pred = build_partition_merge_predicate(
                        lookback_win["target_date_keys"],
                        ["site_key", "event_timestamp_utc", "equipment_key"],
                    )
                    logger.info(f"Merging incremental lookback fact_generation_interval into {gen_path} with predicate: {merge_pred}")
                    DeltaTable.forPath(spark, gen_path).alias("target").merge(
                        fact_gen.alias("source"),
                        merge_pred
                    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                else:
                    logger.info(f"Writing fact_generation_interval to {gen_path} with mode overwrite")
                    fact_gen.write.format("delta").partitionBy("date_key").mode("overwrite").option("mergeSchema", "true").save(gen_path)
                
                # Export active snapshot to clean Parquet for published analytics consumers
                try:
                    published_gen_path = f"s3://{bucket}/gold/published/fact_generation_interval/latest/data/"
                    fact_gen.write.mode("overwrite").parquet(published_gen_path)
                    logger.info(f"Updated latest published Parquet pointer at {published_gen_path}")
                except Exception as pub_gen_err:
                    logger.warning(f"Export to gold/published/fact_generation_interval: {pub_gen_err}")

                audit.update_metrics(records_written=fact_gen.count())
        else:
            logger.info(f"Target scope '{table_target}': skipping fact_generation_interval generation and write.")

        # 2. Build fact_weather_hourly
        if table_target in ("all", "weather_only"):
            # Read pristine NSRDB weather data from dedicated silver table
            nsrdb_silver_path = f"s3://{bucket}/silver/nsrdb_hourly/"
            df_nsrdb = None
            if DeltaTable.isDeltaTable(spark, nsrdb_silver_path):
                try:
                    df_nsrdb = spark.read.format("delta").load(nsrdb_silver_path).select(
                        "latitude",
                        "longitude",
                        "event_timestamp_utc",
                        F.lit("nsrdb").alias("source_system"),
                        F.when((F.col("ghi_w_m2") < 0) | (F.col("ghi_w_m2") == -999.0), F.lit(None).cast("double"))
                         .otherwise(F.col("ghi_w_m2").cast("double")).alias("ghi_w_m2"),
                        "dni_w_m2",
                        "dhi_w_m2",
                        "air_temp_c",
                        "wind_speed_m_s",
                        "relative_humidity_pct",
                        "surface_pressure_hpa",
                        F.col("solar_zenith_angle_deg").alias("solar_zenith_deg"),
                        F.col("clearsky_ghi_w_m2")
                    )
                    logger.info(f"Loaded {df_nsrdb.count()} NSRDB records from {nsrdb_silver_path}")
                except Exception as nsrdb_err:
                    logger.warning(f"Could not load silver NSRDB weather: {nsrdb_err}")

            # Union NSRDB and NASA POWER preserving coordinates from both sources
            if df_nsrdb is not None and df_nasa_weather is not None:
                df_weather = df_nsrdb.unionByName(df_nasa_weather, allowMissingColumns=True)
            elif df_nsrdb is not None:
                df_weather = df_nsrdb
            else:
                df_weather = df_nasa_weather

            if df_weather is not None and lookback_win is not None:
                df_weather = df_weather.filter(
                    (F.col("event_timestamp_utc") >= F.to_timestamp(F.lit(lookback_win["target_start_utc"])))
                    & (F.col("event_timestamp_utc") < F.to_timestamp(F.lit(lookback_win["target_end_exclusive_utc"])))
                )

            if df_weather is not None and df_weather.count() > 0:
                # Robust Coordinate-to-Weather Location Mapping matching CANONICAL_WEATHER_LOCATIONS:
                loc_key_col = F.lit(None).cast("integer")
                for loc in CANONICAL_WEATHER_LOCATIONS:
                    cond = (F.col("latitude") >= loc["lat_min"]) & (F.col("latitude") <= loc["lat_max"]) & \
                           (F.col("longitude") >= loc["lon_min"]) & (F.col("longitude") <= loc["lon_max"])
                    loc_key_col = F.when(cond, F.lit(loc["weather_location_key"])).otherwise(loc_key_col)

                df_with_key = df_weather.withColumn("weather_location_key", loc_key_col)
                df_matched = df_with_key.filter(F.col("weather_location_key").isNotNull())
                df_unmatched = df_with_key.filter(F.col("weather_location_key").isNull())

                unmatched_cnt = df_unmatched.count()
                if unmatched_cnt > 0:
                    quarantine_path = f"s3://{bucket}/quarantine/weather/unmatched_coordinates/"
                    logger.warning(f"Quarantining {unmatched_cnt} weather records with unknown/unmatched coordinates to {quarantine_path}")
                    df_unmatched.write.mode("append").parquet(quarantine_path)
                else:
                    logger.info("Zero weather records with unmatched coordinates. Quarantine count: 0")

                # Local timezone conversion per site
                weather_local_ts = F.when(F.col("weather_location_key") == 4, F.from_utc_timestamp(F.col("event_timestamp_utc"), "Pacific/Honolulu")) \
                                    .when(F.col("weather_location_key") == 3, F.from_utc_timestamp(F.col("event_timestamp_utc"), "America/Phoenix")) \
                                    .otherwise(F.from_utc_timestamp(F.col("event_timestamp_utc"), "America/Denver"))
                weather_date_key = F.date_format(weather_local_ts, "yyyyMMdd").cast("integer")

                # Explicit source precedence: NSRDB primary (1), NASA secondary (2)
                source_rank = F.when(F.col("source_system") == "nsrdb", F.lit(1)).otherwise(F.lit(2))
                window_dedup = Window.partitionBy("weather_location_key", "event_timestamp_utc").orderBy(source_rank)

                fact_weather = df_matched.withColumn("_source_rank", F.row_number().over(window_dedup)) \
                    .filter((F.col("_source_rank") == 1) & (F.col("event_timestamp_utc").isNotNull()) & (weather_date_key.isNotNull())) \
                    .select(
                        F.col("weather_location_key").cast("integer"),
                        weather_date_key.alias("date_key"),
                        "event_timestamp_utc",
                        F.col("ghi_w_m2").cast("double"),
                        F.col("dni_w_m2").cast("double"),
                        F.col("dhi_w_m2").cast("double"),
                        F.col("air_temp_c").cast("double"),
                        F.col("wind_speed_m_s").cast("double"),
                        F.col("relative_humidity_pct").cast("double"),
                        F.col("surface_pressure_hpa").cast("double"),
                        F.col("solar_zenith_deg").cast("double"),
                        F.col("clearsky_ghi_w_m2").cast("double"),
                        F.col("source_system").cast("string")
                    )

                # 1. Write or merge to Delta gold table
                weather_path = f"{gold_facts_path}fact_weather_hourly/"
                incremental_merged = False
                if lookback_win is not None and DeltaTable.isDeltaTable(spark, weather_path):
                    w_merge_pred = build_partition_merge_predicate(
                        lookback_win["target_date_keys"],
                        ["weather_location_key", "event_timestamp_utc"],
                    )
                    logger.info(f"Merging incremental lookback fact_weather_hourly into {weather_path} with predicate: {w_merge_pred}")
                    DeltaTable.forPath(spark, weather_path).alias("target").merge(
                        fact_weather.alias("source"),
                        w_merge_pred
                    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                    incremental_merged = True
                else:
                    logger.info(f"Writing fact_weather_hourly to Delta path {weather_path} with mode overwrite")
                    fact_weather.write.format("delta").partitionBy("date_key").mode("overwrite").option("mergeSchema", "true").save(weather_path)

                # 2. Export complete active snapshot to versioned Parquet and latest pointer
                publish_weather = resolve_weather_publish_dataframe(
                    spark=spark,
                    weather_delta_path=weather_path,
                    batch_weather_df=fact_weather,
                    incremental_merged=incremental_merged,
                )
                versioned_weather_path = f"s3://{bucket}/gold/published/fact_weather_hourly/run_{run_id}/data/"
                published_weather_path = f"s3://{bucket}/gold/published/fact_weather_hourly/latest/data/"
                logger.info(f"Exporting versioned Parquet snapshot to {versioned_weather_path}")
                publish_weather.write.mode("overwrite").parquet(versioned_weather_path)
                logger.info(f"Updating latest published Parquet pointer at {published_weather_path}")
                publish_weather.write.mode("overwrite").parquet(published_weather_path)

                weather_count = fact_weather.count()
                audit.update_metrics(records_written=weather_count)
                logger.info(f"Published fact_weather_hourly complete. Incremental/batch records processed: {weather_count}")
        else:
            logger.info(f"Target scope '{table_target}': skipping fact_weather_hourly generation and write.")

        # -------------------------------------------------------------------------
        # FACT_EIA_STATE_MONTHLY: Monthly Macro Solar Generation Benchmark
        # -------------------------------------------------------------------------
        if table_target in ("all", "eia_only"):
            logger.info("Processing fact_eia_state_monthly from silver/eia_generation/...")
            try:
                s3_client = boto3.client("s3")
                df_silver_eia = spark.read.format("delta").load(f"s3://{bucket}/silver/eia_generation/")
                
                # Dynamic lookup of source_key for EIA from dim_source (never DEFAULT 4)
                eia_source_key = 4
                try:
                    df_dim_source = spark.read.format("delta").load(f"{gold_dim_path}dim_source/")
                    eia_row = df_dim_source.filter(F.col("source_name") == "eia").select("source_key").first()
                    if eia_row and eia_row["source_key"] is not None:
                        eia_source_key = int(eia_row["source_key"])
                except Exception as src_err:
                    logger.warning(f"Could not read dim_source for EIA key lookup: {src_err}. Fallback to registered key 4.")

                # Transform to Gold EIA fact schema
                fact_eia = df_silver_eia.select(
                    F.col("state_code").cast("string"),
                    F.col("state_name").cast("string"),
                    F.col("year").cast("integer"),
                    F.col("month").cast("integer"),
                    F.col("period").alias("year_month").cast("string"),
                    F.col("sector_id").cast("integer"),
                    F.col("sector_name").cast("string"),
                    F.col("fuel_type_id").cast("string"),
                    F.col("fuel_type_desc").cast("string"),
                    F.col("generation_thousand_mwh").cast("double"),
                    F.col("generation_mwh").cast("double"),
                    F.lit(eia_source_key).cast("integer").alias("source_key"),
                    F.col("source_system").cast("string"),
                    F.col("ingestion_run_id").cast("string"),
                    F.col("record_hash").cast("string")
                ).dropDuplicates(["state_code", "year_month", "sector_id", "fuel_type_id"])

                # 1. Write to Delta gold facts table
                gold_eia_path = f"{gold_facts_path}fact_eia_state_monthly/"
                logger.info(f"Writing fact_eia_state_monthly to Delta path {gold_eia_path}")
                fact_eia.write.format("delta").partitionBy("year").mode("overwrite").option("overwriteSchema", "true").save(gold_eia_path)

                # 2. Export active snapshot to versioned Parquet and update latest pointer
                versioned_eia_path = f"s3://{bucket}/gold/published/fact_eia_state_monthly/run_{run_id}/data/"
                published_eia_path = f"s3://{bucket}/gold/published/fact_eia_state_monthly/latest/data/"
                logger.info(f"Exporting versioned Parquet snapshot to {versioned_eia_path}")
                fact_eia.write.mode("overwrite").parquet(versioned_eia_path)
                logger.info(f"Updating latest published Parquet pointer at {published_eia_path}")
                fact_eia.write.mode("overwrite").parquet(published_eia_path)

                # 3. Generate Redshift manifest
                try:
                    prefix = f"gold/published/fact_eia_state_monthly/run_{run_id}/data/"
                    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
                    p_keys = [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".parquet")]
                    if p_keys:
                        generate_redshift_manifest(s3_client, bucket, "fact_eia_state_monthly", p_keys, run_id)
                except Exception as m_err:
                    logger.warning(f"Manifest generation for fact_eia_state_monthly: {m_err}")

                eia_count = fact_eia.count()
                audit.update_metrics(records_written=eia_count)
                logger.info(f"Published fact_eia_state_monthly complete. Total records: {eia_count}")
            except Exception as e:
                logger.warning(f"Skipping fact_eia_state_monthly generation: {e}")

            # -------------------------------------------------------------------------
            # FACT_UTILITY_RATES_MONTHLY: Monthly Retail Utility Rates & Demand Model
            # -------------------------------------------------------------------------
            logger.info("Processing fact_utility_rates_monthly from silver/eia_retail_rates/...")
            try:
                silver_retail_path = f"s3://{bucket}/silver/eia_retail_rates/"
                if DeltaTable.isDeltaTable(spark, silver_retail_path):
                    df_silver_retail = spark.read.format("delta").load(silver_retail_path)
                    fact_retail = df_silver_retail.select(
                        F.col("state_code").cast("string"),
                        F.col("state_name").cast("string"),
                        F.col("year").cast("integer"),
                        F.col("month").cast("integer"),
                        F.col("period").alias("year_month").cast("string"),
                        F.col("sector_id").cast("string"),
                        F.col("sector_name").cast("string"),
                        F.col("price_cents_per_kwh").cast("double"),
                        F.col("revenue_million_dollars").cast("double"),
                        F.col("sales_million_kwh").cast("double"),
                        F.col("customers_count").cast("long"),
                        F.lit(eia_source_key).cast("integer").alias("source_key"),
                        F.col("source_system").cast("string")
                    ).dropDuplicates(["state_code", "year_month", "sector_id"])

                    gold_retail_path = f"{gold_facts_path}fact_utility_rates_monthly/"
                    fact_retail.write.format("delta").partitionBy("year").mode("overwrite").option("overwriteSchema", "true").save(gold_retail_path)
                    fact_retail.write.mode("overwrite").parquet(f"s3://{bucket}/gold/published/fact_utility_rates_monthly/latest/data/")
                    retail_count = fact_retail.count()
                    audit.update_metrics(records_written=retail_count)
                    logger.info(f"Published fact_utility_rates_monthly complete. Total records: {retail_count}")
            except Exception as retail_gold_err:
                logger.warning(f"Skipping fact_utility_rates_monthly generation: {retail_gold_err}")
        else:
            logger.info(f"Target scope '{table_target}': skipping fact_eia_state_monthly and fact_utility_rates_monthly generation.")

    job.commit()


if __name__ == "__main__":
    main()
