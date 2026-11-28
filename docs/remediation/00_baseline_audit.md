# Phase 0 Baseline Audit Report

## 1. Environment & Identity Audit
* **AWS Account ID**: `<AWS_ACCOUNT_ID>`
* **IAM User / Caller ARN**: `arn:aws:iam::<AWS_ACCOUNT_ID>:user/solar-fleet-dev-admin`
* **AWS Region**: `us-east-1`
* **S3 Data Lake Bucket**: `solar-fleet-data-dev-dce2bda6`
* **Redshift Serverless Workgroup**: `default-workgroup`
* **Redshift Database**: `dev`
* **Redshift Schema**: `solar_analytics`
* **Git Repository**: `<REPO_ROOT>`
* **Git Baseline Commit**: `baseline: pre-remediation state before Phase 1`
* **Git Active Branch**: `remediation/master-remediation` (isolated safe working branch)

---

## 2. Verified Active Delta Lake Baseline Snapshot
Delta commit log telemetry was audited directly from S3 JSON commits:

| Delta Table Path | Latest Commit | Active Parquet Files | Active Record Count | Integrity Notes |
| :--- | :---: | :---: | :---: | :--- |
| `s3://.../silver/nsrdb_hourly` | `00000000000000000003.json` | 4 | **28,903** | Preserves location identity across 4 sites: Golden (2,623), Denver (8,760), Phoenix (8,760), Maui (8,760). |
| `s3://.../silver/nasa_power_hourly` | `00000000000000000002.json` | 3 | **840** | Distributed across: Maui (552), Golden (96), Denver (96), Phoenix (96). |
| `s3://.../silver/eia_generation` | `00000000000000000004.json` | 3 | **1,629** | Ingested Jan–Mar 2024 across 63 states/divisions and 14 sectors. Zero duplicate keys. |
| `s3://.../gold/facts/fact_weather_hourly` | `00000000000000000011.json` | 786 | **29,743** | Unified NSRDB + NASA weather fact partitioned by date_key. |

---

## 3. Verified Redshift Serving Warehouse Baseline
Queried directly via AWS Redshift Data API using administrative credentials:

| Redshift Table (`solar_analytics.*`) | Live Row Count | Grain / Distribution Key | Baseline Status |
| :--- | :---: | :--- | :--- |
| `dim_site` | **4** | DISTSTYLE ALL | **PROTECTED BASELINE** (Sites 10, 1202, 1275, 2105) |
| `dim_weather_location` | **4** | DISTSTYLE ALL | **PROTECTED BASELINE** (Centroids 1 to 4) |
| `dim_source` | **4** | DISTSTYLE ALL | **PROTECTED BASELINE** (PVDAQ=1, NSRDB=2, NASA=3, EIA=4) |
| `dim_date` | **4,748** | DISTSTYLE ALL, SORTKEY `date_key` | **PROTECTED BASELINE** (Full calendar dimension) |
| `dim_equipment` | **4** | DISTSTYLE ALL | **PROTECTED BASELINE** (Inverters) |
| `dim_system` | **4** | DISTSTYLE ALL | **PROTECTED BASELINE** (PV Systems) |
| `dim_geography` | **4** | DISTSTYLE ALL | **PROTECTED BASELINE** (States: CO, AZ, HI) |
| `fact_weather_hourly` | **29,743** | KEY(`weather_location_key`), SORTKEY(`date_key`) | **TARGET FOR DEF-NASA SENTINEL REMEDIATION** |
| `fact_generation_interval` | **1,904** | KEY(`site_key`), SORTKEY(`date_key`, `event_timestamp_utc`) | **PROTECTED BASELINE** (Maui Site 2105, 21 days) |
| `fact_plant_daily` | **21** | KEY(`site_key`), SORTKEY(`date_key`) | **PROTECTED BASELINE** (PR=NULL, Availability capped) |
| `fact_energy_loss` | **21** | KEY(`site_key`), SORTKEY(`date_key`) | **PROTECTED BASELINE** (Daily loss classifications) |
| `fact_equipment_performance` | **21** | KEY(`equipment_key`), SORTKEY(`date_key`) | **PROTECTED BASELINE** (Daily inverter performance) |
| `fact_eia_state_monthly` | **1,629** | DISTSTYLE ALL, SORTKEY(`(year_month, state_code)`) | **PROTECTED BASELINE** (Zero duplicates, zero null FKs) |

---

## 4. Initial Forensic Findings on Problem Statements

### 4.1 NASA POWER Sentinel Anomaly Confirmed
The audit query confirmed invalid `-999.0` values for `ghi_w_m2` in Redshift `fact_weather_hourly`:
* Location Key 1 (Golden, CO): **96** records with `ghi_w_m2 = -999.0`
* Location Key 2 (Denver, CO): **96** records with `ghi_w_m2 = -999.0`
* Location Key 3 (Phoenix, AZ): **96** records with `ghi_w_m2 = -999.0`
* Location Key 4 (Maui, HI): **72** records with `ghi_w_m2 = -999.0`
* **Total Negative GHI Records**: **360 records** across all 4 locations.
* **Date Range of Anomalous Records**: `2026-10-25 00:00:00` to `2026-10-28 23:00:00` (near-real-time / future dates where solar irradiance products were unavailable from NASA POWER and filled with the standard missing-value sentinel `-999.0`).

### 4.2 PVDAQ Source Semantics
* Maui Site 2105 telemetry covers Dec 14, 2018 to Jan 3, 2019 (21 days, 1,904 records).
* `irradiance` (POA) is completely missing (`UNMONITORED_SENSOR`).
* `raw_energy` represents an interval reading or cumulative counter that must be strictly audited before making any KPI claims.
* Sampling frequency is nominal 15-minute intervals ($4 \times 24 = 96$ nominal intervals per day), but actual count per day varies due to logger dropout.

### 4.3 Automated Test Suite Health
* Full pytest suite passed 146 of 146 tests (128 unit, 2 contract, 16 integration).
* Testing is isolated and idempotent.
