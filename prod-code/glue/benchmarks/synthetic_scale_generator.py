"""
Synthetic Scale-Test Data Generator
Enterprise Solar Fleet Data Platform

Generates physically valid, contract-compliant synthetic datasets at target scale (10 GB to 1 TB)
for isolated progressive benchmark validation.

Remediation Highlights:
- Dense 100-Site Fleet Model: 2-year calendar window (2020-01-01 to 2021-12-31, 70,176 intervals).
  Concurrent sensor readings across the fleet eliminate multi-century timestamp drift.
- Explicit Labeling: Every record carries `is_synthetic = True` and deterministic `benchmark_run_id`.
- Natural Key Integrity: Deterministic site_id, equipment_id, timestamp spacing.
- Physical Semantics & Domain Invariants:
  - PVDAQ telemetry: AC power follows diurnal solar curve; DC power is NULL for unmonitored sensors.
  - Real Maui Site 2105 (and region 4) preserves unmonitored POA, ambient temp, and module temp (NULL).
  - NSRDB: Non-negative GHI, DNI, DHI, realistic atmospheric parameters.
  - NASA POWER: Valid meteorology, sentinel value sanitization tested.
  - EIA: Full non-collinear state-month matrix (4 states x 24 months = 96 distinct observations).
- Strict Isolation: Writes strictly under isolated benchmark run prefixes.
"""

import sys
import os
import math
import random
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, List, Optional

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        StructType, StructField, StringType, DoubleType, LongType, IntegerType, BooleanType, TimestampType
    )
    HAS_PYSPARK = True
except ImportError:
    F = None
    HAS_PYSPARK = False

# Dense 2-year interval constants (2020-01-01 to 2021-12-31 = 731 days)
TOTAL_15MIN_INTERVALS = 70176
TOTAL_HOURLY_INTERVALS = 17544
CANONICAL_STATES = ["CO", "AZ", "HI", "CA"]


def calculate_rows_for_target_gb(target_gb: float, bytes_per_row: int = 120) -> int:
    """Calculate exact record count to reach target decimal gigabytes."""
    total_bytes = int(target_gb * 1_000_000_000)
    return total_bytes // bytes_per_row


def get_stage_distribution(target_gb: float) -> Dict[str, Any]:
    """
    Allocates workload proportions across the 4 platform sources:
    - PVDAQ High-Frequency Telemetry: 70% of total volume (high interval density)
    - NSRDB Solar Irradiance: 20% of total volume (hourly multi-site grid)
    - NASA POWER Weather: 8% of total volume (hourly multi-parameter)
    - EIA Macro Energy Data: 2% of total volume (monthly state records)
    """
    total_rows = calculate_rows_for_target_gb(target_gb)
    pvdaq_rows = int(total_rows * 0.70)
    nsrdb_rows = int(total_rows * 0.20)
    nasa_rows = int(total_rows * 0.08)
    eia_rows = total_rows - (pvdaq_rows + nsrdb_rows + nasa_rows)
    return {
        "pvdaq_rows": pvdaq_rows,
        "nsrdb_rows": nsrdb_rows,
        "nasa_rows": nasa_rows,
        "eia_rows": eia_rows,
        "total_rows": total_rows,
        "target_decimal_bytes": int(target_gb * 1_000_000_000),
    }


# ==============================================================================
# DETERMINISTIC ROW-LEVEL RECORD GENERATORS (PORTABLE / UNIT-TESTABLE)
# ==============================================================================

def generate_synthetic_pvdaq_record(row_id: int, run_id: str, seed: int = 42) -> Dict[str, Any]:
    """
    Generates a deterministic synthetic PVDAQ telemetry row.
    Guarantees:
      - is_synthetic = True
      - benchmark_run_id = run_id
      - raw_dc_power is None (preserves unmonitored DC contract)
      - raw_ac_power is 0.0 at night, positive diurnal curve during daylight hours
      - Timestamps dense within 2020-01-01 to 2021-12-31 (70,176 intervals)
      - Real Maui Site 2105 semantics: POA and temperatures are None
    """
    rng = random.Random(seed + row_id)
    interval_idx = row_id % TOTAL_15MIN_INTERVALS
    device_idx = row_id // TOTAL_15MIN_INTERVALS
    interval_in_day = interval_idx % 96

    base_time = datetime(2020, 1, 1, 0, 0, tzinfo=timezone.utc) + timedelta(minutes=15 * interval_idx)

    site_idx = device_idx % 100
    if site_idx == 0:
        site_id = "10"
        has_poa = True
    elif site_idx == 1:
        site_id = "1202"
        has_poa = True
    elif site_idx == 2:
        site_id = "1275"
        has_poa = True
    elif site_idx == 3:
        site_id = "2105"
        has_poa = False  # Real Maui Site 2105 lacks on-site POA sensor
    else:
        site_id = f"SYN_SITE_{site_idx + 1:04d}"
        has_poa = ((site_idx % 4) != 3)

    inv_num = device_idx // 100
    equipment_id = f"INV_{site_idx + 1:04d}_{inv_num}"

    # Daylight interval: between 06:00 (interval 24) and 18:00 (interval 72)
    if 24 <= interval_in_day <= 72:
        sin_val = math.sin((interval_in_day - 24) * math.pi / 48.0)
        ac_power = round(sin_val * 100.0 + rng.random() * 5.0, 3)
        poa = round(sin_val * 1000.0 + rng.random() * 20.0, 2) if has_poa else None
        amb_temp = round(20.0 + rng.random() * 15.0, 2) if has_poa else None
        mod_temp = round(25.0 + rng.random() * 25.0, 2) if has_poa else None
    else:
        ac_power = 0.0
        poa = 0.0 if has_poa else None
        amb_temp = round(15.0 + rng.random() * 5.0, 2) if has_poa else None
        mod_temp = round(15.0 + rng.random() * 5.0, 2) if has_poa else None

    return {
        "benchmark_run_id": run_id,
        "is_synthetic": True,
        "site_id": site_id,
        "equipment_id": equipment_id,
        "raw_timestamp": base_time.isoformat(),
        "raw_ac_power": ac_power,
        "raw_dc_power": None,  # Explicit NULL for unmonitored sensor contract
        "raw_poa_irradiance": poa,
        "raw_ambient_temp": amb_temp,
        "raw_module_temp": mod_temp,
        "source_system": "SYNTHETIC_GENERATOR"
    }


def generate_synthetic_nsrdb_record(row_id: int, run_id: str, seed: int = 43) -> Dict[str, Any]:
    """
    Generates a deterministic synthetic NSRDB solar irradiance record.
    Guarantees:
      - is_synthetic = True
      - benchmark_run_id = run_id
      - Non-negative GHI, DNI, DHI (0.0 at night)
      - Dense 2-year hourly intervals across 4 regional weather locations
    """
    rng = random.Random(seed + row_id)
    loc_key = (row_id % 4) + 1
    hour_idx = (row_id // 4) % TOTAL_HOURLY_INTERVALS
    hour_in_day = hour_idx % 24

    base_time = datetime(2020, 1, 1, 0, 0, tzinfo=timezone.utc) + timedelta(hours=hour_idx)

    if 6 <= hour_in_day <= 18:
        sin_val = math.sin((hour_in_day - 6) * math.pi / 12.0)
        ghi = round(sin_val * 950.0 + rng.random() * 15.0, 2)
        dni = round(sin_val * 850.0, 2)
        dhi = round(sin_val * 150.0, 2)
    else:
        ghi = 0.0
        dni = 0.0
        dhi = 0.0

    temp = round(15.0 + rng.random() * 20.0, 2)
    wind = round(2.5 + rng.random() * 5.0, 2)
    pressure = round(950.0 + rng.random() * 50.0, 2)

    return {
        "benchmark_run_id": run_id,
        "is_synthetic": True,
        "weather_location_key": loc_key,
        "event_timestamp_utc": base_time.isoformat(),
        "ghi": max(0.0, ghi),
        "dni": max(0.0, dni),
        "dhi": max(0.0, dhi),
        "air_temperature": temp,
        "wind_speed": wind,
        "surface_pressure": pressure,
        "source_system": "nsrdb"
    }


def generate_synthetic_nasa_record(row_id: int, run_id: str, seed: int = 44) -> Dict[str, Any]:
    """
    Generates a deterministic synthetic NASA POWER meteorology record.
    Guarantees:
      - is_synthetic = True
      - benchmark_run_id = run_id
      - Valid ambient meteorology parameters
      - Sentinel value (-999.0) injection for sanitizer testing
    """
    rng = random.Random(seed + row_id)
    loc_key = (row_id % 4) + 1
    hour_idx = (row_id // 4) % TOTAL_HOURLY_INTERVALS
    hour_in_day = hour_idx % 24

    base_time = datetime(2020, 1, 1, 0, 0, tzinfo=timezone.utc) + timedelta(hours=hour_idx)

    if hour_idx % 2500 == 0:
        sw_dwn = -999.0
    elif 6 <= hour_in_day <= 18:
        sw_dwn = round(math.sin((hour_in_day - 6) * math.pi / 12.0) * 920.0 + rng.random() * 10.0, 2)
    else:
        sw_dwn = 0.0

    return {
        "benchmark_run_id": run_id,
        "is_synthetic": True,
        "weather_location_key": loc_key,
        "event_timestamp_utc": base_time.isoformat(),
        "allsky_sfc_sw_dwn": sw_dwn,
        "t2m": round(14.0 + rng.random() * 18.0, 2),
        "ws2m": round(2.0 + rng.random() * 4.0, 2),
        "ps": round(95.0 + rng.random() * 5.0, 2),
        "source_system": "nasa_power"
    }


def generate_synthetic_eia_record(row_id: int, run_id: str, seed: int = 45) -> Dict[str, Any]:
    """
    Generates a deterministic synthetic EIA monthly record.
    Decouples month and state indices to ensure the full cross-product:
    4 states (CO, AZ, HI, CA) x 24 months (2020-01 to 2021-12) = 96 distinct combinations.
    """
    rng = random.Random(seed + row_id)
    month_offset = row_id % 24
    state_idx = (row_id // 24) % 4

    if month_offset < 12:
        period = f"2020-{month_offset + 1:02d}"
    else:
        period = f"2021-{month_offset - 11:02d}"

    state = CANONICAL_STATES[state_idx]
    gen_val = round(250.0 + rng.random() * 100.0, 2)

    return {
        "benchmark_run_id": run_id,
        "is_synthetic": True,
        "period": period,
        "state": state,
        "fueltypeid": "SUN",
        "generation": gen_val,
        "units": "thousand megawatthours",
        "source_system": "eia"
    }


# ==============================================================================
# PYSPARK SCALE GENERATORS (FOR AWS GLUE BENCHMARK RUNS)
# ==============================================================================

def generate_benchmark_pvdaq(spark, num_rows: int, run_id: str, seed: int = 42):
    """
    Generates synthetic PVDAQ generation interval rows matching the schema contract.
    Dense 100-site 2-year calendar window model with strict unmonitored sensor nulls.
    """
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for generate_benchmark_pvdaq.")

    num_partitions = max(4, num_rows // 2_000_000)
    df = spark.range(0, num_rows, 1, numPartitions=num_partitions).select(
        F.lit(run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        (F.col("id") % TOTAL_15MIN_INTERVALS).alias("interval_idx"),
        (F.col("id") / TOTAL_15MIN_INTERVALS).cast("int").alias("device_idx")
    )

    return df.select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        F.when(F.col("device_idx") % 100 == 0, F.lit("10"))
         .when(F.col("device_idx") % 100 == 1, F.lit("1202"))
         .when(F.col("device_idx") % 100 == 2, F.lit("1275"))
         .when(F.col("device_idx") % 100 == 3, F.lit("2105"))
         .otherwise(F.concat(F.lit("SYN_SITE_"), F.format_string("%04d", (F.col("device_idx") % 100) + 1))).alias("site_id"),
        F.concat(F.lit("INV_"), F.format_string("%04d", (F.col("device_idx") % 100) + 1), F.lit("_"), (F.col("device_idx") / 100).cast("int")).alias("equipment_id"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 15 MINUTES") * F.col("interval_idx")).alias("raw_timestamp"),
        F.when(
            (F.col("interval_idx") % 96 >= 24) & (F.col("interval_idx") % 96 <= 72),
            F.round(F.sin((F.col("interval_idx") % 96 - 24) * 3.14159 / 48.0) * 100.0 + F.rand(seed) * 5.0, 3)
        ).otherwise(F.lit(0.0)).alias("raw_ac_power"),
        F.lit(None).cast(DoubleType()).alias("raw_dc_power"),
        F.when(F.col("device_idx") % 4 == 3, F.lit(None).cast(DoubleType()))
         .when(
            (F.col("interval_idx") % 96 >= 24) & (F.col("interval_idx") % 96 <= 72),
            F.round(F.sin((F.col("interval_idx") % 96 - 24) * 3.14159 / 48.0) * 1000.0 + F.rand(seed + 1) * 20.0, 2)
         ).otherwise(F.lit(0.0)).alias("raw_poa_irradiance"),
        F.when(F.col("device_idx") % 4 == 3, F.lit(None).cast(DoubleType()))
         .otherwise(F.round(F.lit(20.0) + F.rand(seed + 2) * 15.0, 2)).alias("raw_ambient_temp"),
        F.when(F.col("device_idx") % 4 == 3, F.lit(None).cast(DoubleType()))
         .otherwise(F.round(F.lit(25.0) + F.rand(seed + 3) * 25.0, 2)).alias("raw_module_temp"),
        F.lit("SYNTHETIC_GENERATOR").alias("source_system")
    )


def generate_benchmark_nsrdb(spark, num_rows: int, run_id: str, seed: int = 43):
    """Generates synthetic NSRDB solar irradiance hourly records across 4 regional locations."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for generate_benchmark_nsrdb.")

    num_partitions = max(4, num_rows // 2_000_000)
    df = spark.range(0, num_rows, 1, numPartitions=num_partitions).select(
        F.lit(run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        ((F.col("id") % 4) + 1).cast("int").alias("weather_location_key"),
        ((F.col("id") / 4) % TOTAL_HOURLY_INTERVALS).cast("int").alias("hour_idx")
    )

    return df.select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        F.col("weather_location_key"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 1 HOUR") * F.col("hour_idx")).alias("raw_timestamp"),
        F.when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 950.0 + F.rand(seed) * 15.0, 2)
        ).otherwise(F.lit(0.0)).alias("ghi"),
        F.when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 850.0, 2)
        ).otherwise(F.lit(0.0)).alias("dni"),
        F.when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 150.0, 2)
        ).otherwise(F.lit(0.0)).alias("dhi"),
        F.round(F.lit(15.0) + F.rand(seed + 1) * 20.0, 2).alias("air_temperature"),
        F.round(F.lit(2.5) + F.rand(seed + 2) * 5.0, 2).alias("wind_speed"),
        F.round(F.lit(950.0) + F.rand(seed + 3) * 50.0, 2).alias("surface_pressure"),
        F.lit("nsrdb").alias("source_system")
    )


def generate_benchmark_nasa(spark, num_rows: int, run_id: str, seed: int = 44):
    """Generates synthetic NASA POWER hourly meteorology records across 4 regional locations."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for generate_benchmark_nasa.")

    num_partitions = max(4, num_rows // 2_000_000)
    df = spark.range(0, num_rows, 1, numPartitions=num_partitions).select(
        F.lit(run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        ((F.col("id") % 4) + 1).cast("int").alias("weather_location_key"),
        ((F.col("id") / 4) % TOTAL_HOURLY_INTERVALS).cast("int").alias("hour_idx")
    )

    return df.select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        F.col("weather_location_key"),
        (F.to_timestamp(F.lit("2020-01-01 00:00:00")) + F.expr("INTERVAL 1 HOUR") * F.col("hour_idx")).alias("raw_timestamp"),
        F.when(
            F.col("hour_idx") % 2500 == 0, F.lit(-999.0)
        ).when(
            (F.col("hour_idx") % 24 >= 6) & (F.col("hour_idx") % 24 <= 18),
            F.round(F.sin((F.col("hour_idx") % 24 - 6) * 3.14159 / 12.0) * 920.0 + F.rand(seed) * 10.0, 2)
        ).otherwise(F.lit(0.0)).alias("allsky_sfc_sw_dwn"),
        F.round(F.lit(14.0) + F.rand(seed + 1) * 18.0, 2).alias("t2m"),
        F.round(F.lit(2.0) + F.rand(seed + 2) * 4.0, 2).alias("ws2m"),
        F.round(F.lit(95.0) + F.rand(seed + 3) * 5.0, 2).alias("ps"),
        F.lit("nasa_power").alias("source_system")
    )


def generate_benchmark_eia(spark, num_rows: int, run_id: str, seed: int = 45):
    """
    Generates synthetic EIA monthly electricity records.
    Decoupled 4 states x 24 months = 96 combinations matrix.
    """
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for generate_benchmark_eia.")

    num_partitions = max(2, num_rows // 500_000)
    df = spark.range(0, num_rows, 1, numPartitions=num_partitions).select(
        F.lit(run_id).alias("benchmark_run_id"),
        F.lit(True).alias("is_synthetic"),
        (F.col("id") % 24).alias("month_offset"),
        ((F.col("id") / 24) % 4).cast("int").alias("state_idx")
    )

    return df.select(
        F.col("benchmark_run_id"),
        F.col("is_synthetic"),
        F.when(F.col("month_offset") < 12, F.concat(F.lit("2020-"), F.format_string("%02d", F.col("month_offset") + 1)))
         .otherwise(F.concat(F.lit("2021-"), F.format_string("%02d", F.col("month_offset") - 11))).alias("period"),
        F.when(F.col("state_idx") == 0, F.lit("CO"))
         .when(F.col("state_idx") == 1, F.lit("AZ"))
         .when(F.col("state_idx") == 2, F.lit("HI"))
         .otherwise(F.lit("CA")).alias("state"),
        F.lit("SUN").alias("fueltypeid"),
        F.round(F.lit(250.0) + F.rand(seed) * 100.0, 2).alias("generation"),
        F.lit("thousand megawatthours").alias("units"),
        F.lit("eia").alias("source_system")
    )
