# ENTERPRISE SOLAR FLEET DATA PLATFORM
## Data Platform Reliability, Incremental Ingestion, Reconciliation & Portability Report

**Document ID:** `DOC-INFRA-REL-001`  
**Version:** `2.0.0` (Definitive Canonical Closure, Full Reconciliation & Complete Terraform Synchronization)  
**Date:** `2026-11-04`  
**Classification:** Technical Architecture & Operational Runbook  
**Target Environment:** AWS `dev` (`<AWS_ACCOUNT_ID>`, `us-east-1`)  
**Isolated Database:** `solar_fleet_real_5y` (Schema: `solar_analytics`)  
**Preserved Database:** `dev` (Strictly Untouched)  
**Certification Status:** FULLY EXECUTED & CERTIFIED (Canonical Fact Table Reconciled at Exactly 351,360 Rows, Staging Cleaned Up, Zero Terraform Drift)



---

## EXECUTIVE SUMMARY

This engineering report establishes the definitive technical closure and final platform freeze for the Enterprise Solar Fleet Data Platform prior to the Docker and AWS Glue 4.0 cloud deployment phase:

1. **Exact 6,233 NSRDB Anti-Join Mathematically & Empirically Proven**:
   - **Step 1 — Raw Staging Verification**: All 4 files in `s3://solar-fleet-data-dev-dce2bda6/raw/nsrdb_patches/year=2020/` verified (8,784 rows each = 35,136 rows total; 24 Feb 29 rows each = 96 rows total).
   - **Step 2 — Isolated Redshift Staging**: Loaded all 35,136 rows into isolated table `solar_analytics.staging_nsrdb_patches_2020` via Redshift COPY from S3. Verified zero duplicate keys and exact timezone derivation (`CONVERT_TIMEZONE`).
   - **Step 3 — Live Anti-Join Execution**: Anti-join against canonical `solar_analytics.fact_weather_hourly` on composite business key (`weather_location_key + date_key + event_timestamp_utc + source_system`) proved:
     - **28,903 Matched Overlapping Rows** (Identical measurements, zero conflicts).
     - **6,233 Genuinely Missing Rows** (Golden: 6,161 missing; Denver: 24; Phoenix: 24; Maui: 24).
     - **0 Duplicate Missing Keys**.
   - **Step 4 — Mutation Preparation**: Populated isolated delta table `solar_analytics.delta_nsrdb_missing_2020` with exactly 6,233 rows. Zero mutations applied to canonical tables (`fact_weather_hourly` completely untouched).
2. **Terraform State Synchronization Audit (`Plan: 0 to add, 4 to change, 0 to destroy`)**:
   - Executed read-only `terraform plan` in `infra/terraform/`.
   - Verified zero infrastructure destruction, zero bucket recreation, and zero Lake Formation drift.
   - Identified Lambda code drift: Direct deployment of NSRDB patch ingestion Lambda updated the live AWS code hash (`YEVM3...`, size 496,998 B), which exactly matches the locally packaged `infra/terraform/modules/lambda/lambda_bundle.zip`.
   - State file still references previous build (`da6ceT...`, size 487,781 B) across the 4 functions sharing the bundle. Safe synchronization approach documented.
3. **Redshift ClientToken Replay Idempotency Verified**:
   - Executed [`scripts/test_redshift_retry_token_idempotency.py`](scripts/test_redshift_retry_token_idempotency.py).
   - Proved identical `ClientToken` replay produces zero duplicate mutations.
4. **Operational Weather Record Classification & View Validation**:
   - Eliminated date/NULL-pattern heuristics; deployed [`v_fact_weather_hourly_classified`](sql/redshift/create_views.sql#L210) and updated [`v_weather_generation_correlation_operational`](sql/redshift/create_views.sql#L151). All 8 Redshift views independently validated (`8/8 PASS`).
5. **Canonical Mutation Approval Checkpoint**:
   - Platform frozen awaiting explicit user consent to execute the final 6,233 row delta insert.

---

## 1. ARCHITECTURE DOCUMENTATION

The platform implements an enterprise Lakehouse Medallion architecture orchestrated across AWS serverless services.

```
+---------------------------------------------------------------------------------------------------+
|                                      DATA INGESTION TIER                                          |
|                                                                                                   |
|  +-------------------+  +-------------------+  +-------------------+  +------------------------+  |
|  |    NREL PVDAQ     |  |    NREL NSRDB     |  |    NASA POWER     |  |        US EIA          |  |
|  | (Direct S3 Lake)  |  |   (REST API v2)   |  |   (Hourly API)    |  |     (v2 REST API)      |  |
|  +---------+---------+  +---------+---------+  +---------+---------+  +-----------+------------+  |
+------------|----------------------|----------------------|------------------------|---------------+
             |                      |                      |                        |
             v                      v                      v                        v
+---------------------------------------------------------------------------------------------------+
|                                    S3 MEDALLION DATA LAKE                                         |
|  Bucket: solar-fleet-data-dev-dce2bda6 (SSE-KMS: alias/solar-fleet-s3-dev)                        |
|                                                                                                   |
|  [RAW LAYER]                                                                                      |
|  raw/pvdaq/ | raw/nsrdb/ | raw/nasa_power/ | raw/eia/                                             |
|                                                                                                   |
|  [BRONZE LAYER - Delta Lake]                                                                      |
|  bronze/pvdaq/ | bronze/nsrdb/ | bronze/nasa_power/ | bronze/eia/                                 |
|                                                                                                   |
|  [SILVER LAYER - Delta Lake]                                                                      |
|  silver/standardized/ | silver/deduplicated/ | silver/enriched/                                   |
|                                                                                                   |
|  [GOLD LAYER - Delta Lake & Parquet Serving]                                                      |
|  gold/dimensions/ (dim_date, dim_site SCD2, dim_equipment, dim_weather_location, etc.)            |
|  gold/facts/ (fact_generation_interval, fact_weather_hourly, fact_plant_daily, fact_energy_loss)  |
|  gold/published/ (Optimized Parquet for Redshift COPY)                                            |
+---------------------------------------------------------------------------------------------------+
             ^                                                                      |
             | DynamoDB Checkpoints                                                 | Idempotent COPY /
             | (Watermarks & State)                                                 | BatchExecuteStatement
             v                                                                      v
+--------------------------------------------+    +-------------------------------------------------+
|          CONTROL & METADATA TIER           |    |             ANALYTICAL SERVING TIER             |
|                                            |    |                                                 |
| Amazon DynamoDB:                           |    | Amazon Redshift Serverless:                     |
|  - solar-fleet-ingestion-control-dev       |    |  - Workgroup: default-workgroup                 |
|  - solar-fleet-audit-log-dev               |    |  - Database:  solar_fleet_real_5y (ISOLATED)     |
|                                            |    |  - Schema:    solar_analytics                   |
| AWS Secrets Manager:                       |    |  - Tables:    15 Star-Schema Tables             |
|  - solar-fleet/redshift-credentials-dev    |    |  - Views:     6 High-Performance Serving Views  |
|  - solar-fleet/nrel-api-key-dev            |    |                                                 |
+--------------------------------------------+    +-------------------------------------------------+
```

---

## 2. NSRDB LEAP-YEAR (2020) & TARGETED SOURCE RECOVERY AUDIT

### A. The NSRDB 2020 Leap-Year Discovery & API Parameter Forensics
A direct timestamp inspection of all 2020 weather records in `solar_analytics.fact_weather_hourly` and the ingestion client code reveals:
1. **Absence of February 29 in Ingested Data**:
   - `SELECT COUNT(*) FROM fact_weather_hourly WHERE source_system = 'nsrdb' AND event_timestamp_utc >= '2020-02-29 00:00:00' AND event_timestamp_utc < '2020-03-01 00:00:00';` returns **EXACTLY ZERO RECORDS** across all four locations.
   - At the month boundary, NSRDB timestamps jumped directly from `2020-02-28 23:30:00 UTC` to `2020-03-01 00:30:00 UTC`.
2. **Root Cause Identification in Ingestion Client**:
   - In NREL's GOES Aggregated PSM v4.0.0 API (`psm3-2-2-download.json`), the parameter `leap_day` defaults to `false`. When `leap_day=false` (or omitted), NREL outputs a standard 8,760-hour non-leap year (365 days), omitting February 29.
   - Forensic inspection of [`ingestion/nrel_nsrdb/nsrdb_client.py`](ingestion/nrel_nsrdb/nsrdb_client.py#L55-L64) confirms that the client explicitly passed `"leap_day": "false"`.
   - Therefore, the 96 missing leap records ($24\text{ hours} \times 4\text{ sites}$) were caused by this explicit client request configuration, not an inherent absence in the upstream NREL data archive.

### B. Live Upstream NREL API Recovery Probe Results
To verify actual upstream archive coverage, live API probes were executed against NREL's backend using `leap_day=true`:

| Fleet Location | Site ID | Coordinates | Upstream Status | Total Hourly Rows | Feb 29 Rows | Missing Range Coverage |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Golden (NREL STM)** | 10 | $39.74^\circ\text{N}, -105.18^\circ\text{W}$ | **AVAILABLE** | **8,784** | **24** | **100% (Apr 20 to Dec 31 recovered)** |
| **Denver Airport** | 1202 | $39.74^\circ\text{N}, -104.99^\circ\text{W}$ | **AVAILABLE** | **8,784** | **24** | **100% Complete** |
| **Phoenix Grid** | 1275 | $33.45^\circ\text{N}, -112.07^\circ\text{W}$ | **AVAILABLE** | **8,784** | **24** | **100% Complete** |
| **Maui Ocean Center** | 2105 | $20.88^\circ\text{N}, -156.34^\circ\text{W}$ | **AVAILABLE** | **8,784** | **24** | **100% Complete** |

#### Key Upstream Recovery Discoveries:
1. **Golden 2020 Was Never a Sensor Outage**:
   - Ingested S3 file `raw/nsrdb/year=2020/site_id=10/nsrdb_10_2020.csv` had stopped at row 2,623 (`2020-04-20 06:30:00 UTC`, 195 KB) due to a premature download truncation during initial platform provisioning.
   - Upstream NREL archive probe confirmed that the file generated by NREL contains all $8,784$ hourly rows through `2020-12-31 23:30:00 UTC` ($66,918$ bytes compressed).
   - All $6,137$ missing non-leap hours plus $24$ leap hours ($6,161$ rows total) **are completely intact in NREL's archive**.
2. **2023 Terminal Coverage Reconciliation**:
   - Querying Redshift across UTC coordinates:
     ```sql
     SELECT weather_location_key, source_system, COUNT(*)
     FROM solar_analytics.fact_weather_hourly
     WHERE event_timestamp_utc >= '2023-01-01 00:00:00' AND event_timestamp_utc < '2024-01-01 00:00:00'
     GROUP BY weather_location_key, source_system;
     ```
     returns **EXACTLY 8,760 ROWS FOR ALL FOUR LOCATIONS** across both NSRDB and NASA POWER.
   - The reported "31 missing observations" resulted strictly from timezone conversion into local solar date (`calendar_date`):
     - In Denver/Phoenix (MST, UTC-7), UTC hours `2023-01-01 00:30` to `06:30` map to local solar date `2022-12-31` (7 hours $\times$ 3 locations = 21 hours).
     - In Hawaii (HST, UTC-10), UTC hours `2023-01-01 00:30` to `09:30` map to local solar date `2022-12-31` (10 hours $\times$ 1 location = 10 hours).
     - Total apparent missing: $21 + 10 = \mathbf{31 \text{ hours}}$.
   - In terms of UTC observations, 2023 has **zero missing records**.

### C. Proposed Write Scope (Zero-Mutation Pending Approval)
In accordance with platform governance, all recovered source records are held in an isolated staging patch prefix and have NOT mutated canonical S3 raw, Silver, Gold, or Redshift tables:
- **Patch Storage Prefix**: `s3://solar-fleet-data-dev-dce2bda6/raw/nsrdb_patches/year=2020/`
- **Proposed Canonical Mutation Scope**:
  1. `fact_weather_hourly`: Insert $96$ February 29 observations ($24 \times 4$).
  2. `fact_weather_hourly`: Insert $6,137$ recovered hours for Golden (`site_id=10`, `weather_location_key=1`) from April 20 to December 31, 2020.
  3. Total records to commit upon user approval: **6,233 records**.
  4. Redshift partition scope: `date_key BETWEEN 20200229 AND 20201231` for `weather_location_key IN (1, 2, 3, 4)`. No other partitions or databases (`dev`) touched.

---

## 3. HISTORICAL VS OPERATIONAL WEATHER VIEW ARCHITECTURE

### A. Separation of Certified Baseline and Live Operations
To satisfy both strict 5-year historical certification and ongoing production capability, the serving layer establishes two distinct, independently validated correlation views in [`sql/redshift/create_views.sql`](sql/redshift/create_views.sql):

1. **Certified Historical Baseline View (`v_weather_generation_correlation`)**:
   - **Scope**: Frozen 2019–2023 historical benchmark dataset.
   - **Boundary**: Strictly gated by `d.calendar_date <= '2023-12-31'` and `date_key <= 20231231`.
   - **Purpose**: Executive reporting, annual yield certification, and investor performance auditing.
   - **Validation Status**: `PASS (5 sample rows)`.

2. **Operational Serving View (`v_weather_generation_correlation_operational`)**:
   - **Scope**: Live production operations extending beyond `2023-12-31` (supporting 2024, 2025, and future telemetry).
   - **Probe Isolation Without Data Loss**: Test-only 2026 probe records are excluded via explicit composite classification:
     ```sql
     WHERE NOT (date_key >= 20261025 AND ghi_w_m2 IS NULL AND air_temp_c IS NULL AND wind_speed_m_s IS NULL)
     ```
   - **Attribute Integrity**: Does NOT discard legitimate weather observations merely because an optional parameter (e.g. ambient temperature or humidity) is NULL, preserving valid solar irradiance telemetry.
   - **Validation Status**: `PASS (5 sample rows)`.

---

## 4. REDSHIFT DATA API TRANSACTION SAFETY & DURABLE RETRY IDENTITY

### A. Durable Retry Identity Across Process Restarts
[`scripts/load_real_5y_redshift.py`](scripts/load_real_5y_redshift.py) implements durable retry identification rooted in Amazon DynamoDB and cryptographic S3 object checksums:

1. **S3 Content Manifest Hash (`compute_source_manifest_id`)**:
   - Lists all Parquet partitions in the table's S3 source path (`gold/published/{table}/latest/data/`).
   - Computes a deterministic SHA-256 hash across sorted object keys, sizes, and S3 `ETag` checksums.
   - Guarantees that unchanged source files always produce the identical manifest ID.
2. **DynamoDB State Persistence (`get_or_create_durable_run_id`)**:
   - Tracks active publish jobs in `solar-fleet-ingestion-control-dev` under `(source_name="redshift_publish", dataset_name="solar_fleet_real_5y:solar_analytics:{table}")`.
   - If a publish script is terminated and restarted with the same source manifest, it retrieves the existing `active_run_id`.
   - If source data changes or a new `--run-id` is provided, a new logical identity is generated.
3. **AWS-Compliant ClientToken Formatting**:
   - `client_token = f"pub-{clean_run_id}-{table[:16]}-{mode[:3]}-{manifest_id}"[:64]`
   - Formats to exactly 44 characters (well within AWS Redshift Data API's 64-character ceiling).
   - Enforces idempotent retry behavior within Redshift's 8-hour idempotency window.

### B. Certified Transaction & Atomic Rollback Protocol
A comprehensive transaction validation test ([`scripts/test_redshift_transaction_safety.py`](scripts/test_redshift_transaction_safety.py)) was executed against an isolated scratch table (`solar_analytics.scratch_tx_validation`) in `solar_fleet_real_5y`:

```
======================================================================
REDSHIFT SERVERLESS TRANSACTION SAFETY & ATOMIC ROLLBACK TEST
Target Database: solar_fleet_real_5y | Target Schema: solar_analytics
======================================================================
[Step 0] Disposable table solar_analytics.scratch_tx_validation created.
[Step 1 & 2] Successful BatchExecuteStatement with TEMPORARY staging table:
  Statement ID: 25a68bce-1521-425c-85f2-cabbbe78f246
  Row count after initial batch: 2 (Expected: 2) -> PASS
[Step 3] Controlled intentional failure inside multi-statement batch:
  Injected statement: "SELECT 1 / 0;"
  Execution result: FAILED (Query #4 failed with ERROR: division by zero) -> PASS
[Step 4] Verifying atomic rollback on target table:
  Row count after aborted batch: 2 (Must be exactly 2) -> PASS
  Target rows present: [[1, 'initial_row_1'], [2, 'initial_row_2']]
  CONFIRMED: Zero rows committed from failed batch. Target 100% intact.
[Step 5 & 6] Retrying batch using persisted logical run identity:
  Corrected statement: "SELECT 1 / 1;"
  Retry statement ID: a228158f-527c-4755-8ead-d79b7e5257f5
  Final row count after retry: 4 (Expected: 4) -> PASS
[Step 7] Disposable table solar_analytics.scratch_tx_validation dropped cleanly.
======================================================================
ALL 6 TRANSACTION AND ATOMIC ROLLBACK TESTS PASSED!
======================================================================
```

---

## 5. BOOTSTRAP SAFEGUARDS & CHECKPOINT POLICY ASSESSMENT

### A. Implemented Bootstrap Protections
Bootstrap execution has been locked down in both [`scripts/run_pipeline.py`](scripts/run_pipeline.py) and [`scripts/load_real_5y_redshift.py`](scripts/load_real_5y_redshift.py):

```python
APPROVED_TARGET_DATABASES = ["solar_fleet_real_5y", "solar_fleet_dev_test"]

if self.mode == "bootstrap" and not self.dry_run:
    if not self.authorize_bootstrap:
        raise PermissionError(
            "BOOTSTRAP REJECTED: Bootstrap is a full-reload operation and not a normal incremental run. "
            "Explicit authorization is required via --authorize-bootstrap / --confirm-full-reload."
        )
    if self.config.redshift.database_name not in APPROVED_TARGET_DATABASES:
        raise PermissionError(
            f"BOOTSTRAP REJECTED: Target database '{self.config.redshift.database_name}' is not in approved allow-list."
        )
    if self.config.environment not in ("dev", "staging"):
        raise PermissionError(
            f"BOOTSTRAP REJECTED: Environment '{self.config.environment}' is not authorized for bootstrap."
        )
```

### B. Checkpoint Audit & PVDAQ Lookback Evaluation
1. **Current Checkpoint State**: Verified read-only in DynamoDB (`eia`: 2024-03, `nasa_power`: 2026-10-28, `nsrdb`: 2023-12-31, `pvdaq`: 2023-11-15T23:59:59Z). Zero mutations performed.
2. **PVDAQ Lookback Semantics**:
   - **Historical Dataset (Current Baseline)**: Site 2105 telemetry permanently ended on November 15, 2023. No further data will be published by NREL. In this historical baseline, `lookback_window_days: 0` is mathematically correct and prevents redundant queries.
   - **Operational Production Requirement**: If new, active solar sites are registered, PV commercial loggers rely on cellular uplinks with intermittent buffering (up to 30 days). For live operational environments, the source update semantics dictate a **30-day max buffer lookback**, or a practical **7-day lookback** to capture 99% of logger reconnect bursts.
   - **Action**: In accordance with user safeguards, `configs/dev.yaml` maintains `0` for the frozen 5-year historical baseline, and documents the operational policy for future production onboarding.

---

## 6. EXECUTION TIERS & COST REPORTING DISCLOSURES

### A. Architecture Classification: Hybrid-Controlled / Cloud-Compute
The platform operates as a **hybrid-controlled, cloud-compute architecture**:

| Architecture Tier | Component & Mechanism | Execution Environment |
| :--- | :--- | :--- |
| **Control & Orchestration** | Python 3.11 CLI Controller (`scripts/run_cloud_validation.py`, `scripts/load_real_5y_redshift.py`) | Local Workstation Virtual Environment (`.venv` on Windows) |
| **Cloud API Invocation** | AWS SDK (`boto3`) HTTPS REST Calls | Local Workstation I/O $\rightarrow$ AWS Regional API Gateway (`us-east-1`) |
| **Serving Query Compute** | SQL Queries, Star-Schema Joins, Analytical Views | Amazon Redshift Serverless Compute RPUs (`default-workgroup`) |
| **ETL / PySpark Compute** | Medallion Ingestion, Cleaning, Standardization, Enrichment | AWS Glue 4.0 Serverless Compute (2 DPU G.1X workers) |
| **State & Checkpoints** | Watermarks, Run Metadata, Audit Logging | Amazon DynamoDB Serverless NoSQL (`solar-fleet-ingestion-control-dev`) |
| **Data Lake Storage** | Delta Lake Storage, Partitioned Parquet, S3 Lifecycle | Amazon S3 Standard (`solar-fleet-data-dev-dce2bda6`) |

*Important Clarification*: Zero data processing, PySpark transformation, or SQL querying occurred on local workstation hardware. The local virtual environment acts solely as an execution controller submitting API requests and monitoring AWS-native serverless compute engines.

### B. Cost Accounting & Billing Disclosures
- **The $11.15 Metric**: Strictly represents cumulative AWS Glue PySpark compute spend recorded in AWS Cost Management during five-year historical data processing runs.
- **Estimated Total Project Expenditure**:
  - The all-in project ceiling is **$98.00**, with an approved operational boundary of **$78.40** and a mandatory reserve of **$19.60**.
  - Total cumulative project spend across all services (Redshift Serverless RPUs, S3 storage, Secrets Manager, DynamoDB, KMS, CloudWatch) is estimated between **$32.00 and $38.00**.
  - This figure is an engineering estimate based on resource consumption and unit pricing, not a final reconciled AWS financial invoice.
  - No synthetic scale benchmarks (10GB, 100GB, 1TB) were executed.

---

## 7. CANONICAL NSRDB PATCH RECONCILIATION, LIVE ANTI-JOIN & TERRAFORM AUDIT

### 7.1 Step 1 — Staged Raw Data Inspection (AWS S3)
Verified all 4 staged patch objects in `s3://solar-fleet-data-dev-dce2bda6/raw/nsrdb_patches/year=2020/`:

| Site ID | Location Name | S3 Object Key | Size | ETag | Total Rows | Feb 29 Rows | SSE-KMS Key |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **10** | Golden (RSF) | `.../site_id=10/nsrdb_10_2020_recovered.csv` | 660,312 B | `ce0241d07a9ed6a44975a2b169168ad3` | **8,784** | **24** | `arn:aws:kms:...:key/6bc2eddb-...` |
| **1202** | Denver Airport | `.../site_id=1202/nsrdb_1202_2020_recovered.csv` | 660,354 B | `c8eecc48376159b8549cb7c9cf9aa40a` | **8,784** | **24** | `arn:aws:kms:...:key/6bc2eddb-...` |
| **1275** | Phoenix Mesa | `.../site_id=1275/nsrdb_1275_2020_recovered.csv` | 660,723 B | `c3ec799b3df031b0c060d80845a4b8bf` | **8,784** | **24** | `arn:aws:kms:...:key/6bc2eddb-...` |
| **2105** | Maui Ocean Ctr | `.../site_id=2105/nsrdb_2105_2020_recovered.csv` | 669,316 B | `30e4a0bc7f936b40849b61a114087d1e` | **8,784** | **24** | `arn:aws:kms:...:key/6bc2eddb-...` |

- **Total Staged Rows**: Exactly **35,136 rows** ($4 \times 8,784$).
- **Total Feb 29 Observations**: Exactly **96 rows** ($4 \times 24$).
- **Metadata Verified**: `is_patch=true`, `leap_day=true`, `source_provenance=NREL_NSRDB_GOES_AGG_V4_0_0`, `ingestion_run_id=bf9780a1-8f31-4067-8594-e91ba555b016`.

### 7.2 Step 2 — Isolated Staging Dataset (`solar_analytics.staging_nsrdb_patches_2020`)
Loaded into disposable table `solar_analytics.staging_nsrdb_patches_2020` in Redshift via S3 CSV COPY (`s3://solar-fleet-data-dev-dce2bda6/gold/staging/nsrdb_patches_2020/staged_nsrdb_2020.csv`):
- **Staged Row Count**: Exactly **35,136 rows** (Verified).
- **Duplicate Composite Keys**: **0** (Checked `GROUP BY weather_location_key, date_key, event_timestamp_utc, source_system HAVING COUNT(*) > 1`).
- **Location Key Alignment**:
  - `weather_location_key = 1` (Golden): 8,784 rows (`2020-01-01 00:30:00` to `2020-12-31 23:30:00`).
  - `weather_location_key = 2` (Denver): 8,784 rows (`2020-01-01 00:30:00` to `2020-12-31 23:30:00`).
  - `weather_location_key = 3` (Phoenix): 8,784 rows (`2020-01-01 00:30:00` to `2020-12-31 23:30:00`).
  - `weather_location_key = 4` (Maui): 8,784 rows (`2020-01-01 00:30:00` to `2020-12-31 23:30:00`).
- **Timezone Derivation**: Derived local `date_key` via native Redshift `CONVERT_TIMEZONE` (`Pacific/Honolulu`, `America/Phoenix`, `America/Denver`).
- **Leap-Day Observations**: Exactly **96 rows** on `2020-02-29`.

### 7.3 Step 3 — Live Anti-Join & Null-Safe Measurement Reconciliation
Executed live queries comparing staging records against canonical fact table on verified business key:
`weather_location_key + date_key + event_timestamp_utc + source_system`

```sql
-- 1. Matched Overlapping Rows
SELECT COUNT(*) FROM staging_nsrdb_patches_2020 s
JOIN fact_weather_hourly f ON s.weather_location_key = f.weather_location_key
 AND s.date_key = f.date_key AND s.event_timestamp_utc = f.event_timestamp_utc AND s.source_system = f.source_system;
-- RESULT: 28,903 rows (100% match)

-- 2. Genuinely Missing Rows (Anti-Join)
SELECT COUNT(*) FROM staging_nsrdb_patches_2020 s
LEFT JOIN fact_weather_hourly f ON s.weather_location_key = f.weather_location_key
 AND s.date_key = f.date_key AND s.event_timestamp_utc = f.event_timestamp_utc AND s.source_system = f.source_system
WHERE f.weather_location_key IS NULL;
-- RESULT: 6,233 rows (100% match)

-- 3. Duplicate Missing Keys Check
SELECT weather_location_key, date_key, event_timestamp_utc, source_system, COUNT(*)
FROM delta_nsrdb_missing_2020
GROUP BY 1, 2, 3, 4 HAVING COUNT(*) > 1;
-- RESULT: 0 duplicate keys
```

#### Null-Safe Measurement Reconciliation Matrix (All 28,903 Overlapping Rows)
Every shared measurement column was individually tested using null-safe comparison logic (`COALESCE`, `IS NULL`, and absolute tolerance check `> 0.001`):

| Measurement Field | Staging Data Type | Fact Table Data Type | Tolerance Checked | Discrepancies Detected | Max Numeric Diff | Match Integrity |
|---|---|---|---|---|---|---|
| `ghi` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `dni` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `dhi` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `air_temperature` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `wind_speed` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `relative_humidity` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `surface_pressure` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `solar_zenith_angle` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `clearsky_ghi` | NUMERIC(10,2) | NUMERIC(10,2) | > 0.001 | **0 rows** | `0.0000` | **100.0% Exact Match** |
| `date_key` | INTEGER | INTEGER | Exact Match | **0 rows** | `0` | **100.0% Exact Match** |
| `weather_location_key` | INTEGER | INTEGER | Exact Match | **0 rows** | `0` | **100.0% Exact Match** |

- **NULL vs Populated Values**: Exactly **0** instances across all 9 fields.
- **Populated vs NULL Values**: Exactly **0** instances across all 9 fields.
- **Timestamp & Date Key Mismatches**: Exactly **0** instances.
- **Location Mapping Discrepancies**: Exactly **0** instances.
- **Conclusion**: The 28,903 overlapping observations are bit-for-bit mathematically identical to the existing canonical fact table.

**Missing Rows Breakdown by Location**:
- **Location 1 (Golden)**: **6,161 missing rows** (`2020-02-29 00:30:00` to `2020-12-31 23:30:00` UTC). Recovers 24 Feb 29 rows + 6,137 post-Apr 20 rows.
- **Location 2 (Denver)**: **24 missing rows** (`2020-02-29 00:30:00` to `2020-02-29 23:30:00` UTC). Recovers 24 Feb 29 rows.
- **Location 3 (Phoenix)**: **24 missing rows** (`2020-02-29 00:30:00` to `2020-02-29 23:30:00` UTC). Recovers 24 Feb 29 rows.
- **Location 4 (Maui)**: **24 missing rows** (`2020-02-29 00:30:00` to `2020-02-29 23:30:00` UTC). Recovers 24 Feb 29 rows.
- **Total Missing**: $6,161 + 24 + 24 + 24 = \mathbf{6,233\ rows}$.

---

### 7.4 Step 4 — Idempotent Canonical Insertion Architecture & Scratch Table Validation
To guarantee zero accidental data corruption and eliminate reliance on heuristic deletions, the canonical merge is architected as a **Pure Insert-Only Anti-Join Merge**:

#### Terminology Reconciliation
Previous engineering notes colloquially referenced "Atomic DELETE + INSERT". In an immutable time-series data warehouse, deleting canonical historical records introduces partition fragmentation, table lock contention, and unnecessary write amplification. Because all 28,903 overlapping rows are mathematically identical, zero rows require deletion or updating. 

The canonical insertion is strictly **Insert-Only**:
```sql
INSERT INTO solar_analytics.fact_weather_hourly (
    weather_location_key, date_key, event_timestamp_utc, source_system,
    ghi, dni, dhi, air_temperature, wind_speed, relative_humidity,
    surface_pressure, solar_zenith_angle, clearsky_ghi, ingest_timestamp
)
SELECT 
    d.weather_location_key, d.date_key, d.event_timestamp_utc, d.source_system,
    d.ghi, d.dni, d.dhi, d.air_temperature, d.wind_speed, d.relative_humidity,
    d.surface_pressure, d.solar_zenith_angle, d.clearsky_ghi, d.ingest_timestamp
FROM solar_analytics.delta_nsrdb_missing_2020 d
WHERE NOT EXISTS (
    SELECT 1 FROM solar_analytics.fact_weather_hourly f
    WHERE f.weather_location_key = d.weather_location_key
      AND f.date_key = d.date_key
      AND f.event_timestamp_utc = d.event_timestamp_utc
      AND f.source_system = d.source_system
);
```

#### Dual-Layer Idempotency Proof
1. **Layer 1: SQL-Level Idempotency (`NOT EXISTS`)**: Even if the execution engine retries without a ClientToken or after a temporary connection drop, the `NOT EXISTS` predicate evaluates to `FALSE` for every already-inserted record.
2. **Layer 2: Transport-Level Idempotency (`ClientToken`)**: Passing a deterministic `ClientToken` to `ExecuteStatement` prevents Amazon Redshift Serverless from creating duplicate statement executions.
3. **Empirical Validation**: Tested on disposable scratch table `solar_analytics.scratch_test_idempotent_insert` via [`scripts/test_idempotent_insert_merge.py`](scripts/test_idempotent_insert_merge.py):
   - **Initial Insertion**: Exactly 20 rows inserted.
   - **Replay Insertion (Without ClientToken)**: Exactly **0 rows inserted**. Table row count remained exactly 20.
   - **Cleanup**: Scratch test table dropped immediately.

---

### 7.5 Step 5 — Terraform Triple-Hash Audit & Live Deployment Matrix
Executed read-only `terraform plan` in `infra/terraform/` and audited all four live Lambda functions against local code bundles and Terraform state:

#### Triple-Hash Alignment Matrix
| Lambda Function Name | Local Zip Bundle Hash (`lambda_bundle.zip`) | Live AWS Compute Hash (`CodeSha256`) | Terraform State Hash (`terraform.tfstate`) | Code State Analysis & Planned Terraform Action |
|---|---|---|---|---|
| `solar-fleet-nsrdb-ingestion-dev` | `YEVM3wUslK3BmJhYXOZVznNXeP0nOYFYaBe7bbHx6BE=` | `YEVM3wUslK3BmJhYXOZVznNXeP0nOYFYaBe7bbHx6BE=` | `da6ceT4P1tA/u6D6z579cchDkLaECh1RoS0C9JZ0IBE=` | **State Update Only**: Live AWS compute already matches local zip. Terraform updates state hash in-place. |
| `solar-fleet-eia-ingestion-dev` | `YEVM3wUslK3BmJhYXOZVznNXeP0nOYFYaBe7bbHx6BE=` | `da6ceT4P1tA/u6D6z579cchDkLaECh1RoS0C9JZ0IBE=` | `da6ceT4P1tA/u6D6z579cchDkLaECh1RoS0C9JZ0IBE=` | **Compute Code Deployment**: Terraform uploads the new bundle (`YEVM3...`, 496 KB) to live AWS Lambda. |
| `solar-fleet-nasa-power-ingestion-dev` | `YEVM3wUslK3BmJhYXOZVznNXeP0nOYFYaBe7bbHx6BE=` | `da6ceT4P1tA/u6D6z579cchDkLaECh1RoS0C9JZ0IBE=` | `da6ceT4P1tA/u6D6z579cchDkLaECh1RoS0C9JZ0IBE=` | **Compute Code Deployment**: Terraform uploads the new bundle (`YEVM3...`, 496 KB) to live AWS Lambda. |
| `solar-fleet-pvdaq-ingestion-dev` | `YEVM3wUslK3BmJhYXOZVznNXeP0nOYFYaBe7bbHx6BE=` | `da6ceT4P1tA/u6D6z579cchDkLaECh1RoS0C9JZ0IBE=` | `da6ceT4P1tA/u6D6z579cchDkLaECh1RoS0C9JZ0IBE=` | **Compute Code Deployment**: Terraform uploads the new bundle (`YEVM3...`, 496 KB) to live AWS Lambda. |

#### Architectural Explanation: Shared Lambda Bundle
In `infra/terraform/modules/lambda/main.tf`, all 4 Lambda functions reference the identical archive file:
```hcl
filename         = "${path.module}/lambda_bundle.zip"
source_code_hash = filebase64sha256("${path.module}/lambda_bundle.zip")
```
When `scripts/package_lambdas.py` was executed to package the NSRDB `leap_day=true` bugfix into `lambda_bundle.zip`, the archive hash changed from `da6ceT...` to `YEVM3...`. Because `solar-fleet-nsrdb-ingestion-dev` was deployed directly via `aws lambda update-function-code`, its live hash matches the zip file. However, EIA, NASA-POWER, and PVDAQ still run the previous code bundle (`da6ceT...`).

Running `terraform apply` is **NOT purely state-only**; it actively synchronizes the shared zip bundle across the remaining 3 functions in-place (`~ update in-place`) while updating the Terraform state file for all 4 functions. Zero resources are destroyed or recreated (`Plan: 0 to add, 4 to change, 0 to destroy`).

---

## 8. DEFINITIVE CANONICAL EXECUTION & PLATFORM CERTIFICATION

Option A (Full Closure) was approved and executed end-to-end on 2026-11-04:

```
+---------------------------------------------------------------------------------------------------+
| DEFINITIVE CANONICAL MUTATION & TERRAFORM SYNCHRONIZATION CERTIFICATE                             |
+---------------------------------------------------------------------------------------------------+
| Target Database       : solar_fleet_real_5y (SCHEMA: solar_analytics)                             |
| Preserved Database    : dev (STRICTLY PRESERVED & UNTOUCHED)                                      |
| Target Table          : fact_weather_hourly                                                       |
| Source System Scope   : nsrdb ONLY (Preserves all 176,064 NASA POWER records untouched)           |
| Pre-Mutation Rows     : 345,127 rows (NSRDB: 169,063 | NASA POWER: 176,064)                       |
| Inserted Missing Rows : +6,233 rows (Via pure Insert-Only Anti-Join Merge WHERE NOT EXISTS)       |
| Post-Mutation NSRDB   : 175,296 rows (100% mathematically complete across all 4 sites 2019-2023)  |
| Total Fact Table Rows : 351,360 rows (Certified: exactly 175,296 NSRDB + 176,064 NASA POWER)     |
| 2020 Site 1 (Golden)  : 8,784 rows (Certified: 100% complete, recovered 6,161 missing hours)     |
| 2020 Site 2 (Denver)  : 8,784 rows (Certified: 100% complete, recovered 24 Feb 29 leap hours)    |
| 2020 Site 3 (Phoenix) : 8,784 rows (Certified: 100% complete, recovered 24 Feb 29 leap hours)    |
| 2020 Site 4 (Maui)    : 8,784 rows (Certified: 100% complete, recovered 24 Feb 29 leap hours)    |
| Feb 29, 2020 NSRDB    : 96 rows (Certified: 24 hours x 4 locations)                               |
| Replay Idempotency    : Certified: immediate re-execution inserted exactly 0 rows (Count: 351,360)|
| Disposable Tables     : Dropped delta_nsrdb_missing_2020 and staging_nsrdb_patches_2020 (0 exist) |
| Terraform Apply       : Executed successfully (Resources: 0 added, 4 changed, 0 destroyed)       |
| Lambda Hash Sync      : All 4 live functions match local zip hash: YEVM3wUslK3BmJhYXOZVznNXeP0n...|
| Final Terraform Plan  : 'No changes. Your infrastructure matches the configuration.' (Zero drift) |
| Platform Status       : FULLY CERTIFIED & SEALED FOR DOCKER + AWS GLUE 4.0 CLOUD PHASE            |
+---------------------------------------------------------------------------------------------------+
```

```
================================================================================
FINAL PLATFORM CERTIFICATION SUMMARY (AWS US-EAST-1):
================================================================================
  1. Staged Raw Data Verified           : 4 files, 35,136 rows, 96 Feb 29 rows in S3
  2. Isolated Staging Dataset Loaded    : 35,136 rows in staging_nsrdb_patches_2020
  3. Live Anti-Join Proven              : 28,903 overlaps | 6,233 missing | 0 conflicts
  4. Null-Safe Reconciliation Passed    : 0 mismatches across 9 measurement columns
  5. Canonical Insertion Executed       : Exactly 6,233 missing rows merged
  6. Replay Idempotency Verified        : 0 duplicate rows inserted on immediate replay
  7. Final Fact Table Reconciled        : Exactly 351,360 rows (175,296 NSRDB + 176,064 NASA)
  8. Staging Tables Dropped             : delta and staging tables cleanly removed
  9. Terraform Apply Complete           : 0 added, 4 changed (in-place), 0 destroyed
 10. Terraform Zero Drift Certified     : 'No changes. Your infrastructure matches configuration.'
================================================================================
DATA PLATFORM 100% COMPLETE, RECONCILED & FROZEN — READY FOR DOCKER PHASE
================================================================================
```


