# Phase 1 Remediation Report: NASA POWER Sentinel & Weather Data Quality

## 1. Executive Summary & Problem Resolution

* **Defect Identified**: Previously reported -999.0 W/m² GHI values in Redshift `solar_analytics.fact_weather_hourly` across weather locations 1 (Golden: 96), 2 (Denver: 96), 3 (Phoenix: 96), and 4 (Maui: 72), totaling 360 anomalous records.
* **Root Cause Forensics**: NASA POWER API populates missing observations or forecast intervals with the missing-value sentinel `-999.0` (or `-99.0`, `-999`). In `05_silver_standardize.py` and `09_gold_generation.py`, these sentinels were previously passed through or uncalibrated, causing invalid negative irradiance and negative surface pressure (`-9990.0 hPa`) to be published.
* **Remediation Executed**:
  1. Updated `glue/silver/05_silver_standardize.py` (`standardize_nasa_power`): Applied strict physical bounds and sentinel filtering across all NASA POWER meteorological parameters (`ALLSKY_SFC_SW_DWN`, `CLRSKY_SFC_SW_DWN`, `T2M`, `WS2M`/`WS10M`, `RH2M`, `PS`, `PRECTOTCORR`). Missing sentinels and physically invalid negative values are converted to `NULL` (never physical zeroes). Added `data_quality_flag = 'MISSING_IRRADIANCE_SENTINEL'` for lineage tracking.
  2. Updated `glue/gold/09_gold_generation.py`: Added explicit sentinel and non-negative guards on both Silver Delta reads and raw fallback parser.
  3. Synchronized updated Glue scripts and rebuilt `glue_package.zip` to `s3://solar-fleet-data-dev-dce2bda6/scripts/glue/`.
  4. Executed targeted Glue job `solar-fleet-05_silver_standardize-dev` (`JobRunId: jr_f948ec9dfe46e90d2686a82d2cefe5de6828f585d4d0ff18b4a97d21ce12a8a2`) with `--source_target nasa_only`.
  5. Executed targeted Glue job `solar-fleet-09_gold_generation-dev` (`JobRunId: jr_6543e7aa3a8a5772a7381b4dc589eb3b74b57cc6d8efc9efeaca49f2140386ff`) with `--table_target weather_only`. Exported versioned Parquet snapshot `run_a2c22868-4d9d-4e88-93db-2bccc4f51093` (29,743 rows).
  6. Staged in Redshift Serverless via `stg_fact_weather_hourly`, validated 0 negative GHI, 0 duplicates, 0 null mandatory keys, and performed an atomic transaction-safe swap (`BEGIN TRANSACTION; DELETE FROM ...; INSERT INTO ... SELECT * FROM stg...; COMMIT;`) with ZERO TRUNCATE.

---

## 2. Before vs. After Parity & Distribution Matrix

### S3 Silver Delta `silver/nasa_power_hourly/`
* **Total Active Records**: **840** (Maui: 552, Golden: 96, Denver: 96, Phoenix: 96).
* **Before**: 360 records contained `-999.0` for all meteorological parameters.
* **After**: 360 records in partition `year=2026` have all parameters nullified (`nullCount: 360`) with `data_quality_flag = 'MISSING_IRRADIANCE_SENTINEL'`. The 480 historical 2018–2019 Maui records remain 100% valid with physical readings.

### Redshift Serving Table `solar_analytics.fact_weather_hourly`

| Metric / Attribute | Baseline Before | Staging Gate Validation | Serving Table After | Status / Variance |
| :--- | :---: | :---: | :---: | :--- |
| **Total Row Count** | 29,743 | 29,743 | **29,743** | **RECONCILED TO BASELINE** |
| **Negative GHI Count (< 0)** | 360 | 0 | **0** | **DEFECT RESOLVED** |
| **Null GHI Count** | 0 | 360 | **360** | **CORRECTLY NULLIFIED** |
| **Duplicate Keys** | 0 | 0 | **0** | **ZERO DUPLICATES** |
| **Null Surrogate Keys / Timestamps**| 0 | 0 | **0** | **ZERO ORPHAN KEYS** |
| **Location 1 (Golden, CO)** | 2,719 | 2,719 | **2,719** | Min GHI: 0.0, Max: 1025.0, Null: 96 |
| **Location 2 (Denver, CO)** | 8,856 | 8,856 | **8,856** | Min GHI: 0.0, Max: 1045.0, Null: 96 |
| **Location 3 (Phoenix, AZ)** | 8,856 | 8,856 | **8,856** | Min GHI: 0.0, Max: 1084.0, Null: 96 |
| **Location 4 (Maui, HI)** | 9,312 | 9,312 | **9,312** | Min GHI: 0.0, Max: 1048.0, Null: 72 |

---

## 3. Targeted Test Verification

Added automated unit tests in [`tests/unit/test_priority_remediation.py`](tests/unit/test_priority_remediation.py):
1. `test_nasa_power_sentinel_nullification_in_silver`: Validates parameter-by-parameter sentinel conversion, physical range bounding, and surface pressure conversion.
2. `test_gold_weather_irradiance_non_negative_invariant`: Validates that Gold fact enforces $GHI \ge 0\,\text{W/m}^2$ and maps missing values to NULL across both NSRDB and NASA POWER.
All 13 priority remediation unit tests pass cleanly.
