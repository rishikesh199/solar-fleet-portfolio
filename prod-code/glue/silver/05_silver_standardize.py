"""Silver standardization job for multi-source solar data."""
import logging
import sys
import uuid

try:
    import pyspark.sql.functions as F
    from pyspark.sql.window import Window
    from pyspark.sql.types import StringType, DoubleType, TimestampType
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    F = None
    SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    StringType = DoubleType = TimestampType = None
    Window = None
    HAS_PYSPARK = False

from glue.utils.audit import AuditLogger
from glue.utils.unit_utils import UnitConverter

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def standardize_pvdaq(df):
    """Standardize PVDAQ solar telemetry with defensible interval energy derivation and physical sensor semantics."""
    # Maui Site 2105 has NO physical DC current sensor and NO physical DC power sensor.
    # Therefore DC power and inverter efficiency must remain NULL.
    # Maui Site 2105 has NO directly measured POA irradiance (only horizontal GHI/DNI).
    # Therefore POA irradiance must remain NULL.
    # Under silver/pv_measurements DQ contract (pvdaq_power_non_negative), Silver power must be >= 0 or NULL;
    # invalid negative/non-finite raw_ac_power stays preserved in Bronze while Silver sets ac_power_kw to NULL,
    # prevents invalid power from generating integrated energy, and retains anomaly flags in data_quality_flag.

    raw_ac_raw = F.col("raw_ac_power").cast("double")
    is_non_finite_ac = raw_ac_raw.isNotNull() & (
        F.isnan(raw_ac_raw)
        | (raw_ac_raw == F.lit(float("inf")))
        | (raw_ac_raw == F.lit(float("-inf")))
    )
    is_negative_ac = raw_ac_raw.isNotNull() & ~is_non_finite_ac & (raw_ac_raw < 0.0)
    is_invalid_ac = is_non_finite_ac | is_negative_ac
    power_anomaly_col = (
        F.when(is_non_finite_ac, F.lit("NON_FINITE_AC_POWER"))
         .when(is_negative_ac, F.lit("NEGATIVE_AC_POWER"))
         .otherwise(F.lit(None).cast("string"))
    )

    # 1. AC power mapping (from meter or inverters); invalid readings become NULL (never coerced to 0.0)
    ac_col = (
        F.when(raw_ac_raw.isNull() | is_invalid_ac, F.lit(None).cast("double"))
         .when(raw_ac_raw > 5000.0, raw_ac_raw / 1000.0)
         .otherwise(raw_ac_raw)
    )

    # 2. Extract equipment stream from _file_name if equipment_id is absent
    eq_from_file = F.when(
        F.col("_file_name").rlike(r"2105_([a-zA-Z0-9_]+)_data\.csv"),
        F.concat(F.lit("2105_"), F.regexp_extract(F.col("_file_name"), r"2105_([a-zA-Z0-9_]+)_data\.csv", 1))
    ).otherwise(F.concat(F.col("system_id"), F.lit("_inv01")))

    eq_val = F.col("equipment_id") if "equipment_id" in df.columns else eq_from_file

    raw_energy = F.col("raw_energy") if "raw_energy" in df.columns else (F.col("energy") if "energy" in df.columns else F.lit(None))
    energy_scaled = F.when(raw_energy > 100000.0, raw_energy / 1000.0).otherwise(raw_energy)

    df_base = df \
        .withColumn(
            "system_id",
            F.when((F.col("system_id").isNull()) | (F.lower(F.trim(F.col("system_id"))) == "unknown"), F.lit("2105"))
             .otherwise(F.lower(F.trim(F.col("system_id"))))
        ) \
        .withColumn("site_id", F.col("system_id")) \
        .withColumn(
            "equipment_id",
            F.when(eq_val.isNotNull() & (eq_val != "") & (eq_val != "UNKNOWN"), eq_val)
             .otherwise(F.concat(F.col("system_id"), F.lit("_inv01")))
        ) \
        .withColumn(
            "event_timestamp_utc",
            F.coalesce(
                F.to_timestamp(F.col("raw_timestamp")),
                F.to_timestamp(F.col("raw_timestamp"), "yyyy-MM-dd HH:mm:ss"),
                F.to_timestamp(F.col("raw_timestamp"), "MM/dd/yyyy HH:mm:ss")
            )
        ) \
        .withColumn("_invalid_ac_power", is_invalid_ac) \
        .withColumn("_power_anomaly_flag", power_anomaly_col) \
        .withColumn("ac_power_kw", ac_col.cast("double")) \
        .withColumn("dc_power_kw", F.lit(None).cast("double")) \
        .withColumn("poa_irradiance_w_m2", F.lit(None).cast("double")) \
        .withColumn("ambient_temp_c", F.col("ambient_temp").cast("double") if "ambient_temp" in df.columns else F.lit(None).cast("double")) \
        .withColumn("module_temp_c", F.col("module_temp").cast("double") if "module_temp" in df.columns else F.lit(None).cast("double"))

    # Window over equipment sorted by event timestamp to compute actual delta_hours and meter deltas
    w = Window.partitionBy("equipment_id").orderBy("event_timestamp_utc")
    df_windowed = df_base \
        .withColumn("prev_ts", F.lag("event_timestamp_utc", 1).over(w)) \
        .withColumn(
            "delta_hours",
            F.when(
                F.col("prev_ts").isNotNull(),
                (F.col("event_timestamp_utc").cast("long") - F.col("prev_ts").cast("long")) / 3600.0
            ).otherwise(F.lit(0.25))
        ) \
        .withColumn("prev_raw_energy", F.lag(energy_scaled, 1).over(w)) \
        .withColumn(
            "meter_delta",
            F.when(
                (energy_scaled.isNotNull()) & (F.col("prev_raw_energy").isNotNull()),
                energy_scaled - F.col("prev_raw_energy")
            ).otherwise(None)
        ) \
        .withColumn(
            "integrated_energy",
            F.when(F.col("_invalid_ac_power"), F.lit(None).cast("double"))
             .otherwise(F.coalesce(F.col("ac_power_kw"), F.lit(0.0)) * F.greatest(F.col("delta_hours"), F.lit(0.0)))
        )

    has_valid_meter_delta = F.col("meter_delta").isNotNull() & ~F.isnan(F.col("meter_delta")) & (F.col("meter_delta") >= 0.0)
    base_dq_flag = (
        F.when(F.col("event_timestamp_utc").isNull(), F.lit("INVALID_TIMESTAMP"))
         .when((F.col("meter_delta").isNotNull()) & (F.col("meter_delta") < 0), F.lit("METER_RESET"))
         .when(F.col("delta_hours") > 2.0, F.lit("EXCESSIVE_GAP"))
         .when(F.col("delta_hours") <= 0.0, F.lit("IRREGULAR_INTERVAL"))
         .otherwise(F.lit("VALID"))
    )
    combined_dq_flag = (
        F.when(F.col("_power_anomaly_flag").isNull(), base_dq_flag)
         .when(base_dq_flag == F.lit("VALID"), F.col("_power_anomaly_flag"))
         .otherwise(F.concat(base_dq_flag, F.lit("|"), F.col("_power_anomaly_flag")))
    )

    df_out = df_windowed \
        .withColumn(
            "energy_derivation_method",
            F.when(has_valid_meter_delta, F.lit("METER_DELTA"))
             .when(F.col("_invalid_ac_power"), F.lit("INVALID_POWER"))
             .when((F.col("meter_delta").isNotNull()) & (F.col("meter_delta") < 0), F.lit("POWER_INTEGRATION"))
             .when(energy_scaled.isNotNull(), F.lit("REPORTED"))
             .otherwise(F.lit("POWER_INTEGRATION"))
        ) \
        .withColumn(
            "energy_kwh",
            F.when(has_valid_meter_delta, F.col("meter_delta"))
             .when(F.col("_invalid_ac_power"), F.lit(None).cast("double"))
             .otherwise(F.col("integrated_energy"))
        ) \
        .withColumn("inverter_efficiency", F.lit(None).cast("double")) \
        .withColumn(
            "is_daytime",
            F.when(F.col("ac_power_kw").isNotNull() & (F.col("ac_power_kw") > 0.05), F.lit(True))
             .otherwise(F.lit(False))
        ) \
        .withColumn("data_quality_flag", combined_dq_flag) \
        .withColumn("source_system", F.lit("pvdaq"))

    return df_out.select(
        "site_id", "system_id", "equipment_id", "event_timestamp_utc",
        "ac_power_kw", "dc_power_kw", "energy_kwh", "energy_derivation_method",
        "poa_irradiance_w_m2", "ambient_temp_c", "module_temp_c", "inverter_efficiency",
        "is_daytime", "data_quality_flag", "source_system"
    )


def standardize_nsrdb(df):
    """Standardize NSRDB hourly solar radiation with resilient NLR v4 column mapping."""
    temp_col = F.col("air_temperature").cast("double") if "air_temperature" in df.columns else (
        F.col("temperature").cast("double") if "temperature" in df.columns else F.lit(None).cast("double")
    )
    pressure_col = F.col("surface_pressure").cast("double") if "surface_pressure" in df.columns else (
        F.col("pressure").cast("double") if "pressure" in df.columns else F.lit(None).cast("double")
    )
    clearsky_col = F.col("clearsky_ghi").cast("double") if "clearsky_ghi" in df.columns else F.lit(None).cast("double")
    zenith_col = F.col("solar_zenith_angle").cast("double") if "solar_zenith_angle" in df.columns else F.lit(None).cast("double")
    is_daytime_expr = (zenith_col < 90.0) if "solar_zenith_angle" in df.columns else F.lit(True)

    site_col = F.col("site_id").cast("string") if "site_id" in df.columns else F.lit(None).cast("string")

    df_out = df \
        .withColumn("site_id", site_col) \
        .withColumn("location_id", F.concat(F.lit("LOC_"), F.round(F.col("latitude"), 2).cast("string"), F.lit("_"), F.round(F.col("longitude"), 2).cast("string"))) \
        .withColumn("event_timestamp_utc", F.to_timestamp(F.col("raw_timestamp"))) \
        .withColumn("ghi_w_m2", F.col("ghi").cast("double")) \
        .withColumn("dni_w_m2", F.col("dni").cast("double")) \
        .withColumn("dhi_w_m2", F.col("dhi").cast("double")) \
        .withColumn("clearsky_ghi_w_m2", clearsky_col) \
        .withColumn("air_temp_c", temp_col) \
        .withColumn("wind_speed_m_s", F.col("wind_speed").cast("double") if "wind_speed" in df.columns else F.lit(None).cast("double")) \
        .withColumn("surface_pressure_hpa", pressure_col) \
        .withColumn("relative_humidity_pct", F.col("relative_humidity").cast("double") if "relative_humidity" in df.columns else F.lit(None).cast("double")) \
        .withColumn("solar_zenith_angle_deg", zenith_col) \
        .withColumn("is_daytime", is_daytime_expr) \
        .withColumn("source_system", F.lit("nsrdb"))

    return df_out.select(
        "site_id", "location_id", "latitude", "longitude", "event_timestamp_utc",
        "ghi_w_m2", "dni_w_m2", "dhi_w_m2", "clearsky_ghi_w_m2",
        "air_temp_c", "wind_speed_m_s", "surface_pressure_hpa",
        "relative_humidity_pct", "solar_zenith_angle_deg", "is_daytime", "source_system"
    )


def standardize_nasa_power(df):
    """Standardize NASA POWER hourly meteorology with explicit unit documentation and sentinel handling.
    
    NASA POWER reports ALLSKY_SFC_SW_DWN and CLRSKY_SFC_SW_DWN as hourly integrated 
    solar energy in Wh/m^2 per hour.
    Conversion factor to mean hourly irradiance:
        Mean Irradiance (W/m^2) = Hourly Energy (Wh/m^2) / Interval Duration (1.0 h) = 1.0 W/m^2.

    Sentinel / Missing Value Rules:
        NASA POWER designates missing data as -999.0, -999, or -99.0.
        Irradiance must be >= 0 W/m^2 and <= 1500 W/m^2; any negative value (sentinel) is converted to NULL.
        Surface pressure (ps) in kPa must be > 30 kPa and <= 115 kPa before multiplying by 10 to obtain hPa.
        Temperature (t2m) valid range is -60 °C to +65 °C; sentinels <= -90 °C are converted to NULL.
        Wind speed (ws10m/ws2m) valid range is >= 0 m/s; negative values are converted to NULL.
        Relative humidity (rh2m) valid range is 0% to 100%; negative values are converted to NULL.
        Precipitation (prectotcorr) valid range is >= 0 mm/hr; negative values are converted to NULL.
    """
    def clean_param(col_name, min_val=None, max_val=None):
        if col_name not in df.columns:
            return F.lit(None).cast("double")
        c = F.col(col_name).cast("double")
        cond = c.isNull() | (c == -999.0) | (c == -999) | (c == -99.0)
        if min_val is not None:
            cond = cond | (c < min_val)
        if max_val is not None:
            cond = cond | (c > max_val)
        return F.when(cond, F.lit(None).cast("double")).otherwise(c)

    # Convert surface pressure from kPa to hPa (1 kPa = 10 hPa) after nullifying sentinels
    ps_clean = clean_param("ps", min_val=30.0, max_val=115.0)
    hpa_col = F.when(ps_clean.isNotNull(), ps_clean * 10.0).otherwise(F.lit(None).cast("double"))

    # Hourly energy Wh/m2 / 1.0 hr = average irradiance W/m2 (bounded >= 0 and <= 1500)
    allsky_irradiance = clean_param("allsky_sfc_sw_dwn", min_val=0.0, max_val=1500.0)
    clrsky_irradiance = clean_param("clrsky_sfc_sw_dwn", min_val=0.0, max_val=1500.0)
    air_temp = clean_param("t2m", min_val=-60.0, max_val=65.0)
    wind_speed = clean_param("ws10m", min_val=0.0, max_val=100.0) if "ws10m" in df.columns else clean_param("ws2m", min_val=0.0, max_val=100.0)
    rel_humidity = clean_param("rh2m", min_val=0.0, max_val=100.0)
    precipitation = clean_param("prectotcorr", min_val=0.0, max_val=300.0)

    # Data quality flag explaining missing irradiance
    dq_flag = F.when(allsky_irradiance.isNull(), F.lit("MISSING_IRRADIANCE_SENTINEL")).otherwise(F.lit("VALID"))

    df_out = df \
        .withColumn("location_id", F.concat(F.lit("loc_"), F.round(F.col("latitude"), 2).cast("string"), F.lit("_"), F.round(F.col("longitude"), 2).cast("string"))) \
        .withColumn("event_timestamp_utc", F.to_timestamp(F.col("raw_timestamp"), "yyyyMMddHH")) \
        .withColumn("allsky_sfc_sw_dwn_w_m2", allsky_irradiance) \
        .withColumn("clrsky_sfc_sw_dwn_w_m2", clrsky_irradiance) \
        .withColumn("air_temp_c", air_temp) \
        .withColumn("wind_speed_m_s", wind_speed) \
        .withColumn("relative_humidity_pct", rel_humidity) \
        .withColumn("surface_pressure_hpa", hpa_col) \
        .withColumn("precipitation_mm_hr", precipitation) \
        .withColumn("data_quality_flag", dq_flag) \
        .withColumn("source_system", F.lit("nasa_power"))

    return df_out.select(
        "location_id", "latitude", "longitude", "event_timestamp_utc",
        "allsky_sfc_sw_dwn_w_m2", "clrsky_sfc_sw_dwn_w_m2",
        "air_temp_c", "wind_speed_m_s", "relative_humidity_pct",
        "surface_pressure_hpa", "precipitation_mm_hr", "data_quality_flag", "source_system"
    )


def standardize_eia(df):
    """Standardize US EIA monthly solar generation, preserving full source grain and lineage."""
    mwh_col = F.col("generation").cast("double") * 1000.0

    df_out = df \
        .withColumn("period", F.col("period")) \
        .withColumn("year", F.substring(F.col("period"), 1, 4).cast("integer")) \
        .withColumn("month", F.substring(F.col("period"), 6, 2).cast("integer")) \
        .withColumn("state_code", F.col("location")) \
        .withColumn("state_name", F.col("stateDescription") if "stateDescription" in df.columns else F.lit(None).cast("string")) \
        .withColumn("sector_id", F.col("sectorid").cast("integer") if "sectorid" in df.columns else F.lit(None).cast("integer")) \
        .withColumn("sector_name", F.col("sectorDescription") if "sectorDescription" in df.columns else F.lit(None).cast("string")) \
        .withColumn("fuel_type_id", F.col("fueltypeid") if "fueltypeid" in df.columns else F.lit("SUN")) \
        .withColumn("fuel_type_desc", F.col("fuelTypeDescription") if "fuelTypeDescription" in df.columns else F.lit("solar")) \
        .withColumn("generation_thousand_mwh", F.col("generation").cast("double")) \
        .withColumn("generation_mwh", mwh_col.cast("double")) \
        .withColumn("source_system", F.lit("eia")) \
        .withColumn("ingestion_run_id", F.col("_ingestion_run_id") if "_ingestion_run_id" in df.columns else F.lit(None).cast("string")) \
        .withColumn("record_hash", F.col("_record_hash") if "_record_hash" in df.columns else F.lit(None).cast("string"))

    # Natural key deduplication: state_code + period + sector_id + fuel_type_id
    window_eia = Window.partitionBy("state_code", "period", "sector_id", "fuel_type_id").orderBy(
        F.col("_ingest_timestamp").desc() if "_ingest_timestamp" in df.columns else F.lit(1)
    )
    df_dedup = df_out.withColumn("_rn", F.row_number().over(window_eia)).filter(F.col("_rn") == 1).drop("_rn")

    return df_dedup.select(
        "period", "year", "month", "state_code", "state_name", "sector_id", "sector_name",
        "fuel_type_id", "fuel_type_desc", "generation_thousand_mwh", "generation_mwh",
        "source_system", "ingestion_run_id", "record_hash"
    )


def standardize_eia_retail(df):
    """Standardize US EIA Form 861M monthly retail electricity prices."""
    state_col = F.coalesce(
        F.col("stateDescription") if "stateDescription" in df.columns else F.lit(None),
        F.col("stateid") if "stateid" in df.columns else F.lit(None),
        F.col("location") if "location" in df.columns else F.lit("US")
    )
    df_out = df \
        .withColumn("period", F.col("period")) \
        .withColumn("year", F.substring(F.col("period"), 1, 4).cast("integer")) \
        .withColumn("month", F.substring(F.col("period"), 6, 2).cast("integer")) \
        .withColumn("state_code", F.coalesce(F.col("stateid") if "stateid" in df.columns else F.lit(None), F.col("location") if "location" in df.columns else F.lit("US"))) \
        .withColumn("state_name", F.col("stateDescription") if "stateDescription" in df.columns else F.lit(None).cast("string")) \
        .withColumn("sector_id", F.col("sectorid").cast("string") if "sectorid" in df.columns else F.lit(None).cast("string")) \
        .withColumn("sector_name", F.col("sectorName") if "sectorName" in df.columns else (F.col("sectorDescription") if "sectorDescription" in df.columns else F.lit(None).cast("string"))) \
        .withColumn("price_cents_per_kwh", F.col("price").cast("double") if "price" in df.columns else F.lit(None).cast("double")) \
        .withColumn("revenue_million_dollars", F.col("revenue").cast("double") if "revenue" in df.columns else F.lit(None).cast("double")) \
        .withColumn("sales_million_kwh", F.col("sales").cast("double") if "sales" in df.columns else F.lit(None).cast("double")) \
        .withColumn("customers_count", F.col("customers").cast("long") if "customers" in df.columns else F.lit(None).cast("long")) \
        .withColumn("source_system", F.lit("eia_861m"))

    window_retail = Window.partitionBy("state_code", "period", "sector_id").orderBy(
        F.col("_ingest_timestamp").desc() if "_ingest_timestamp" in df.columns else F.lit(1)
    )
    return df_out.withColumn("_rn", F.row_number().over(window_retail)).filter(F.col("_rn") == 1).drop("_rn")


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

    from glue.utils.spark_optimization import apply_aqe_runtime_config, compute_lookback_window
    apply_aqe_runtime_config(spark)

    bucket = args['data_lake_bucket']
    environment = args['environment']
    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"

    run_id = str(uuid.uuid4())
    logger.info(f"Starting Silver Standardization for {args['run_date']}, run_id: {run_id}")

    # Parse optional source_target, execution_mode, and lookback_days arguments
    source_target = "all"
    execution_mode = "standard"
    lookback_days = 0
    for i, arg in enumerate(sys.argv):
        if arg in ("--source_target", "-source_target") and i + 1 < len(sys.argv):
            source_target = sys.argv[i + 1]
        if arg in ("--execution_mode", "-execution_mode") and i + 1 < len(sys.argv):
            execution_mode = sys.argv[i + 1].strip().lower()
        if arg in ("--lookback_days", "-lookback_days") and i + 1 < len(sys.argv):
            lookback_days = int(sys.argv[i + 1])
    if execution_mode == "incremental" and lookback_days == 0:
        lookback_days = 3

    lookback_win = (
        compute_lookback_window(args['run_date'], lookback_days=lookback_days, boundary_pad_days=1)
        if lookback_days > 0
        else None
    )
    logger.info(f"Active source_target: {source_target}, execution_mode: {execution_mode}, lookback_days: {lookback_days}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system=source_target,
        dataset="silver_standardized",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        # 1. Process PVDAQ
        if source_target in ("all", "pvdaq_only"):
            try:
                df_pvdaq = spark.read.format("delta").load(f"s3://{bucket}/bronze/pvdaq/")
                if lookback_win is not None:
                    # Include boundary_pad_days=1 seed day so Window.lag() at target_start 00:00 has valid prior reading
                    df_pvdaq = df_pvdaq.filter(
                        (F.to_timestamp(F.col("raw_timestamp")) >= F.to_timestamp(F.lit(lookback_win["seed_start_utc"])))
                        & (F.to_timestamp(F.col("raw_timestamp")) < F.to_timestamp(F.lit(lookback_win["target_end_exclusive_utc"])))
                    )
                std_pvdaq = standardize_pvdaq(df_pvdaq)
                if lookback_win is not None:
                    std_pvdaq = std_pvdaq.filter(
                        (F.col("event_timestamp_utc") >= F.to_timestamp(F.lit(lookback_win["target_start_utc"])))
                        & (F.col("event_timestamp_utc") < F.to_timestamp(F.lit(lookback_win["target_end_exclusive_utc"])))
                    )
                std_pvdaq = std_pvdaq \
                    .withColumn("year", F.year("event_timestamp_utc")) \
                    .withColumn("month", F.month("event_timestamp_utc"))

                pvdaq_path = f"s3://{bucket}/silver/pv_measurements/"
                if lookback_win is not None and DeltaTable.isDeltaTable(spark, pvdaq_path):
                    years_csv = ", ".join(str(y) for y in lookback_win["target_years"])
                    dt_pv = DeltaTable.forPath(spark, pvdaq_path)
                    dt_pv.alias("t").merge(
                        std_pvdaq.alias("s"),
                        f"t.year IN ({years_csv}) AND t.site_id = s.site_id AND t.equipment_id = s.equipment_id AND t.event_timestamp_utc = s.event_timestamp_utc"
                    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                    logger.info(f"Merged incremental lookback PVDAQ ({lookback_win['target_start_date']}..{lookback_win['target_end_date']}) into {pvdaq_path}")
                else:
                    std_pvdaq.write.format("delta").partitionBy("year", "month").mode("overwrite").option("overwriteSchema", "true").save(pvdaq_path)
                    logger.info("Wrote silver/pv_measurements/ with overwriteSchema")
                audit.update_metrics(records_written=std_pvdaq.count())
            except Exception as e:
                logger.warning(f"Skipping PVDAQ silver standardization: {e}")
        else:
            logger.info("Skipping PVDAQ (source_target != all/pvdaq_only)")

        # 2. Process NSRDB
        if source_target in ("all", "nsrdb_only"):
            try:
                df_nsrdb = spark.read.format("delta").load(f"s3://{bucket}/bronze/nsrdb/")
                if lookback_win is not None:
                    df_nsrdb = df_nsrdb.filter(F.col("year").isin(lookback_win["target_years"]))
                std_nsrdb = standardize_nsrdb(df_nsrdb)
                if lookback_win is not None:
                    std_nsrdb = std_nsrdb.filter(
                        (F.col("event_timestamp_utc") >= F.to_timestamp(F.lit(lookback_win["target_start_utc"])))
                        & (F.col("event_timestamp_utc") < F.to_timestamp(F.lit(lookback_win["target_end_exclusive_utc"])))
                    )
                std_nsrdb = std_nsrdb \
                    .withColumn("year", F.year("event_timestamp_utc")) \
                    .dropDuplicates(["location_id", "event_timestamp_utc", "source_system"])
                nsrdb_path = f"s3://{bucket}/silver/nsrdb_hourly/"
                if lookback_win is not None and DeltaTable.isDeltaTable(spark, nsrdb_path):
                    years_csv = ", ".join(str(y) for y in lookback_win["target_years"])
                    dt_nsrdb = DeltaTable.forPath(spark, nsrdb_path)
                    dt_nsrdb.alias("t").merge(
                        std_nsrdb.alias("s"),
                        f"t.year IN ({years_csv}) AND t.location_id = s.location_id AND t.event_timestamp_utc = s.event_timestamp_utc AND t.source_system = s.source_system"
                    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                else:
                    std_nsrdb.write.format("delta").partitionBy("year").mode("overwrite").option("overwriteSchema", "true").save(nsrdb_path)
                nsrdb_written = std_nsrdb.count()
                audit.update_metrics(records_written=nsrdb_written)
                logger.info(f"Wrote silver/nsrdb_hourly/ with {nsrdb_written} records.")
            except Exception as e:
                logger.warning(f"Skipping NSRDB silver standardization: {e}")
        else:
            logger.info("Skipping NSRDB (source_target != all/nsrdb_only)")

        # 3. Process NASA POWER
        if source_target in ("all", "nasa_only", "weather_only"):
            try:
                df_nasa = spark.read.format("delta").load(f"s3://{bucket}/bronze/nasa_power/")
                std_nasa = standardize_nasa_power(df_nasa)
                if lookback_win is not None:
                    std_nasa = std_nasa.filter(
                        (F.col("event_timestamp_utc") >= F.to_timestamp(F.lit(lookback_win["target_start_utc"])))
                        & (F.col("event_timestamp_utc") < F.to_timestamp(F.lit(lookback_win["target_end_exclusive_utc"])))
                    )
                std_nasa = std_nasa \
                    .withColumn("year", F.year("event_timestamp_utc")) \
                    .dropDuplicates(["location_id", "event_timestamp_utc"])
                nasa_path = f"s3://{bucket}/silver/nasa_power_hourly/"
                if lookback_win is not None and DeltaTable.isDeltaTable(spark, nasa_path):
                    years_csv = ", ".join(str(y) for y in lookback_win["target_years"])
                    dt_nasa = DeltaTable.forPath(spark, nasa_path)
                    dt_nasa.alias("t").merge(
                        std_nasa.alias("s"),
                        f"t.year IN ({years_csv}) AND t.location_id = s.location_id AND t.event_timestamp_utc = s.event_timestamp_utc"
                    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                else:
                    std_nasa.write.format("delta").partitionBy("year").mode("overwrite").option("mergeSchema", "true").save(nasa_path)
                audit.update_metrics(records_written=std_nasa.count())
                logger.info("Wrote silver/nasa_power_hourly/")
            except Exception as e:
                logger.warning(f"Skipping NASA POWER silver standardization: {e}")
        else:
            logger.info("Skipping NASA POWER (source_target != all/nasa_only/weather_only)")

        # 4. Process EIA Form 923 and Form 861M
        if source_target in ("all", "eia_only"):
            try:
                df_eia = spark.read.format("delta").load(f"s3://{bucket}/bronze/eia/")
                std_eia = standardize_eia(df_eia)
                eia_path = f"s3://{bucket}/silver/eia_generation/"
                std_eia.write.format("delta").partitionBy("year").mode("overwrite").option("overwriteSchema", "true").save(eia_path)
                eia_count = std_eia.count()
                audit.update_metrics(records_written=eia_count)
                logger.info(f"Wrote silver/eia_generation/ with overwrite mode: {eia_count} records")
            except Exception as e:
                logger.warning(f"Skipping EIA silver standardization: {e}")

            try:
                df_retail = spark.read.format("delta").load(f"s3://{bucket}/bronze/eia_retail_sales/")
                std_retail = standardize_eia_retail(df_retail)
                retail_path = f"s3://{bucket}/silver/eia_retail_rates/"
                std_retail.write.format("delta").partitionBy("year").mode("overwrite").option("overwriteSchema", "true").save(retail_path)
                logger.info(f"Wrote silver/eia_retail_rates/: {std_retail.count()} records")
            except Exception as e:
                logger.warning(f"Skipping EIA retail silver standardization: {e}")
        else:
            logger.info("Skipping EIA (source_target != all/eia_only)")

        # 5. Maintain unified silver/standardized/ view for backward compatibility
        try:
            std_path = f"s3://{bucket}/silver/standardized/"

            def _merge_unified(df_u):
                if DeltaTable.isDeltaTable(spark, std_path):
                    dt = DeltaTable.forPath(spark, std_path)
                    dt.alias("t").merge(
                        df_u.alias("s"),
                        "t.source_system = s.source_system AND "
                        "coalesce(t.site_id, '') = coalesce(s.site_id, '') AND "
                        "coalesce(t.equipment_id, '') = coalesce(s.equipment_id, '') AND "
                        "t.event_timestamp_utc = s.event_timestamp_utc"
                    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                else:
                    df_u.write.format("delta").partitionBy("source_system", "year").mode("append").option("mergeSchema", "true").save(std_path)

            if "std_pvdaq" in locals():
                unified = std_pvdaq.select(
                    "site_id", "system_id", "equipment_id", "event_timestamp_utc",
                    "ac_power_kw", "dc_power_kw", "energy_kwh",
                    F.col("poa_irradiance_w_m2").alias("irradiance_wm2"),
                    F.col("ambient_temp_c").alias("temperature_c"),
                    "source_system", "year"
                )
                _merge_unified(unified)

            if "std_nsrdb" in locals():
                unified_nsrdb = std_nsrdb.select(
                    F.coalesce(F.col("site_id"), F.col("location_id")).alias("site_id"),
                    F.lit(None).cast("string").alias("system_id"),
                    F.lit(None).cast("string").alias("equipment_id"),
                    "event_timestamp_utc",
                    F.lit(None).cast("double").alias("ac_power_kw"),
                    F.lit(None).cast("double").alias("dc_power_kw"),
                    F.lit(None).cast("double").alias("energy_kwh"),
                    F.col("ghi_w_m2").alias("irradiance_wm2"),
                    F.col("air_temp_c").alias("temperature_c"),
                    "source_system", "year"
                )
                _merge_unified(unified_nsrdb)

            if "std_nasa" in locals():
                unified_nasa = std_nasa.select(
                    F.col("location_id").alias("site_id"),
                    F.lit(None).cast("string").alias("system_id"),
                    F.lit(None).cast("string").alias("equipment_id"),
                    "event_timestamp_utc",
                    F.lit(None).cast("double").alias("ac_power_kw"),
                    F.lit(None).cast("double").alias("dc_power_kw"),
                    F.lit(None).cast("double").alias("energy_kwh"),
                    F.col("allsky_sfc_sw_dwn_w_m2").alias("irradiance_wm2"),
                    F.col("air_temp_c").alias("temperature_c"),
                    "source_system", "year"
                )
                _merge_unified(unified_nasa)
        except Exception as e:
            logger.warning(f"Skipping unified silver view: {e}")

    job.commit()


if __name__ == "__main__":
    main()
