# STRICT DATA PROVENANCE AND ISOLATION SPECIFICATION
**Project:** Enterprise Solar Fleet Data Platform  
**Environment:** AWS DEV (`<AWS_ACCOUNT_ID>`) | **Region:** `us-east-1`  
**S3 Bucket:** `solar-fleet-data-dev-dce2bda6`  
**Branch:** `remediation/master-remediation`  
**Classification:** MANDATORY EXECUTION CONTROL — GENUINE DATA ONLY  

---

## 1. Prohibited Code and Execution Paths

To guarantee that no synthetic records, benchmark artifacts, or mock generators contaminate the genuine five-year data lakehouse and analytical Redshift warehouse, the following assets are strictly prohibited from execution, dependency inclusion, or data copying:

### 1.1. Prohibited AWS Glue Job Entrypoints
The following AWS Glue jobs are strictly designated for synthetic scale benchmarking and **MUST NEVER** be triggered, referenced, or reused as ingestion entrypoints:
- `solar-fleet-benchmark-stage1-dev` (10 GB synthetic benchmark)
- `solar-fleet-benchmark-stage2-100gb-dev` (100 GB synthetic benchmark)
- `solar-fleet-benchmark-stage3-1tb-dev` (1 TB synthetic benchmark)
- `solar-fleet-benchmark-remediation-dev` (Remediation benchmark runner)
- `solar-fleet-test-idempotency-dev` (Standalone synthetic Delta MERGE idempotency test)

### 1.2. Prohibited Modules and Scripts
The following source code modules are strictly quarantined from the production execution path:
- `glue/benchmarks/synthetic_scale_generator.py` (Contains synthetic row generators and PySpark row multipliers)
- `glue/benchmarks/benchmark_stage1_10gb.py`
- `glue/benchmarks/benchmark_stage2_100gb.py`
- `glue/benchmarks/benchmark_stage3_1tb.py`
- `glue/benchmarks/benchmark_stage_orchestrator.py`
- `glue/benchmarks/test_delta_merge_idempotency.py`

### 1.3. Prohibited Storage Prefixes and Data Sources
- **`s3://solar-fleet-data-dev-dce2bda6/scale-tests/*`**: No object, directory, Delta table, manifest, or event log under `scale-tests/` may be read, merged, copied, or referenced by canonical production jobs.
- **Mock Generators and Fallbacks**: Any code path that attempts to synthesize or fabricate records when an external API or S3 prefix is unavailable is strictly prohibited. If an upstream source is unavailable, execution must fail fast and alert; synthetic records must never be injected as a fallback.

---

## 2. Allowed Code Reuse & Dependency Verification

Only verified production components and previously validated transformation logic may be executed:

### 2.1. Approved Canonical Pipeline Job Entrypoints

| Pipeline Stage | AWS Glue Job Name | Deployed Script Location | Function |
| :--- | :--- | :--- | :--- |
| **Bronze (PVDAQ)** | `solar-fleet-01_bronze_pvdaq-dev` | `s3://.../scripts/glue/01_bronze_pvdaq.py` | Ingests genuine Maui 2105 telemetry from `raw/pvdaq/` |
| **Bronze (NSRDB)** | `solar-fleet-02_bronze_nsrdb-dev` | `s3://.../scripts/glue/02_bronze_nsrdb.py` | Ingests genuine satellite solar radiation from `raw/nsrdb/` |
| **Bronze (NASA)** | `solar-fleet-03_bronze_nasa_power-dev` | `s3://.../scripts/glue/03_bronze_nasa_power.py` | Ingests genuine atmospheric weather from `raw/nasa_power/` |
| **Bronze (EIA)** | `solar-fleet-04_bronze_eia-dev` | `s3://.../scripts/glue/04_bronze_eia.py` | Ingests genuine operational & price data from `raw/eia/` |
| **Silver (Standardize)** | `solar-fleet-05_silver_standardize-dev` | `s3://.../scripts/glue/05_silver_standardize.py` | Normalizes units, timestamps, and schema |
| **Silver (Deduplicate)**| `solar-fleet-06_silver_deduplicate-dev` | `s3://.../scripts/glue/06_silver_deduplicate.py` | Deduplicates on natural business keys |
| **Silver (Enrich)** | `solar-fleet-07_silver_enrich-dev` | `s3://.../scripts/glue/07_silver_enrich.py` | Spatial and temporal enrichment |
| **Gold (Dimensions)** | `solar-fleet-08_gold_dimensions-dev` | `s3://.../scripts/glue/08_gold_dimensions.py` | Builds star-schema dimension tables |
| **Gold (Generation)** | `solar-fleet-09_gold_generation-dev` | `s3://.../scripts/glue/09_gold_generation.py` | Builds interval generation facts |
| **Gold (Energy Loss)**| `solar-fleet-10_gold_energy_loss-dev` | `s3://.../scripts/glue/10_gold_energy_loss.py` | Computes modeled loss & classifications |
| **Gold (Daily Metrics)**| `solar-fleet-11_gold_daily_metrics-dev` | `s3://.../scripts/glue/11_gold_daily_metrics.py` | Aggregates daily plant PR & KPIs |
| **Gold (Redshift)** | `solar-fleet-12_publish_redshift-dev` | `s3://.../scripts/glue/12_publish_redshift.py` | Loads Gold tables into Redshift Serverless |
| **Data Quality** | `solar-fleet-dq_runner-dev` | `s3://.../scripts/glue/dq_runner.py` | Executes 30+ DQ rulesets and quarantines |

### 2.2. Dependency Proof
An automated scan of all Python files in `glue/bronze/`, `glue/silver/`, `glue/gold/`, `glue/utils/`, `glue/dq/`, and `ingestion/` confirms:
- **Zero imports** from `glue.benchmarks` or `glue.benchmarks.synthetic_scale_generator`.
- **Zero references** to `scale-tests/` or synthetic row materializers.
- **Zero synthetic fallback logic**.
- All shared transformations (`unit_utils`, `timestamp_utils`, `dedup`, `quality`, `audit`, `scd2`) operate strictly on DataFrames passed from genuine ingestion entrypoints.

---

## 3. Mandatory Source Provenance Architecture

Every single record ingested into the canonical lakehouse must carry verifiable cryptographic and operational provenance back to its genuine upstream source.

```
┌────────────────────────────────────────────────────────────────────────┐
│                      GENUINE UPSTREAM SOURCE                           │
│ (OEDI S3, NLR NSRDB API, NASA POWER API, US EIA Open Data API v2)     │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│                         RAW LANDING ZONE                               │
│ s3://solar-fleet-data-dev-dce2bda6/raw/{source}/...                    │
│ Raw HTTP response / untouched CSV / JSON payload                       │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼ [Provenance Tagging]
┌────────────────────────────────────────────────────────────────────────┐
│                        BRONZE DELTA LAYER                              │
│ - _source_system      : "pvdaq" | "nsrdb" | "nasa_power" | "eia"      │
│ - _source_uri         : Full S3 URI or API endpoint URL                │
│ - _file_name          : Original file/object name                      │
│ - _record_hash        : SHA-256 of natural business keys               │
│ - _ingestion_run_id   : UUID of specific pipeline execution            │
│ - _ingest_timestamp   : ISO-8601 UTC execution timestamp               │
│ - raw_timestamp       : Exact unparsed string from source instrument   │
│ - is_synthetic        : FALSE (Applied only upon verified provenance)  │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼ [Lineage Preservation]
┌────────────────────────────────────────────────────────────────────────┐
│                   SILVER & GOLD MEDALLION LAYERS                       │
│ Provenance attributes and is_synthetic = FALSE are propagated          │
│ continuously through Silver, Gold Facts, and Redshift Serving Tables   │
└────────────────────────────────────────────────────────────────────────┘
```

### 3.1. Provenance Attribute Definitions

| Provenance Attribute | Schema Type | Enforcement Mechanism | Failure Action |
| :--- | :--- | :--- | :--- |
| **`_source_system`** | `STRING` | Hardcoded constant in each source adapter (`pvdaq`, `nsrdb`, `nasa_power`, `eia`) | Pipeline halts if missing |
| **`_source_uri`** | `STRING` | S3 URI of raw object or API request endpoint | Quarantined if unresolvable |
| **`_file_name`** | `STRING` | S3 object basename (e.g. `2105_meter_data.csv`) | Quarantined if empty |
| **`_record_hash`** | `STRING` | Cryptographic SHA-256 computed across natural key tuple | Rejected if duplicate/null |
| **`_ingestion_run_id`** | `STRING` | UUID generated per job execution and logged to DynamoDB audit log | Job aborts if unset |
| **`_ingest_timestamp`** | `TIMESTAMP` | System UTC timestamp when worker processed raw row | Replaced with job start time |
| **`raw_timestamp`** | `STRING` | Exact raw string emitted by instrument logger prior to parsing | Marked `INVALID_TIMESTAMP` |
| **`is_synthetic`** | `BOOLEAN` | Set to `FALSE` **only** after validating origin against verified raw manifests | Marked `TRUE` / Quarantined |

### 3.2. Prohibition of Blind Provenance Labeling
Setting `is_synthetic = false` blindly without validating raw source origin is strictly forbidden:
- Records that cannot be joined or matched to an existing raw S3 object in `raw/` must be routed to `s3://.../quarantine/{source}/unverified_provenance/`.
- The quarantine reason must be logged as `UNVERIFIED_SOURCE_PROVENANCE`.
- Quarantined records will never enter Silver, Gold, or Redshift.

---

## 4. Execution Gates & Pre-Flight Checks

Before and after every stage of processing, the platform enforces strict automated execution gates:

### 4.1. Gate 1: Pre-Transformation Source Verification
Before any Bronze Glue job executes:
1. **Source Origin Inspection**:
   - For PVDAQ: Confirm raw CSVs in `raw/pvdaq/` originated from `s3://oedi-data-lake/pvdaq/2023-solar-data-prize/2105_OEDI/data/`.
   - For NSRDB: Confirm raw CSVs originated from `https://developer.nlr.gov/api/nsrdb/v2/solar/`.
   - For NASA POWER: Confirm raw JSONs originated from `https://power.larc.nasa.gov/api/temporal/`.
   - For EIA: Confirm raw JSONs originated from `https://api.eia.gov/v2/electricity/`.
2. **Isolation Audit**:
   - Verify that the Glue job input path is strictly within `raw/{source}/` and does **not** contain the substring `scale-tests`.
   - Verify that environment variable `BENCHMARK_MODE` is disabled (`false`).
   - Verify that output destination paths are strictly within canonical prefixes: `bronze/`, `silver/`, `gold/`.

### 4.2. Gate 2: In-Flight Quality and Quarantine Gate
During Silver transformation:
1. **Deduplication Audit**:
   - Records with matching natural keys are deduplicated using window ranking (`ROW_NUMBER() OVER (...)`).
   - Duplicate records are routed to `quarantine/duplicates/` with provenance preserved.
2. **Data Quality Rules Engine (`glue/dq/dq_runner.py`)**:
   - Checks completeness, physical range boundaries, referential integrity, and timestamp validity.
   - Any record failing critical DQ checks is isolated in `quarantine/{source}/`.

### 4.3. Gate 3: Post-Loading Warehouse Integrity Gate
Following the completion of `solar-fleet-12_publish_redshift-dev`:
1. **Zero-Synthetic Verification Query**:
   Execute the following validation query across all Redshift fact and dimension tables:
   ```sql
   SELECT COUNT(*) AS synthetic_record_count
   FROM solar_analytics.fact_generation_interval
   WHERE is_synthetic = TRUE OR _source_system = 'SYNTHETIC_GENERATOR';
   ```
   **Acceptance Criteria**: `synthetic_record_count == 0`. If $> 0$, the load is deemed compromised, Redshift tables are rolled back, and an alert is published.
2. **Provenance Traceability Audit**:
   Verify that 100% of rows in Redshift have valid `_source_system`, `_ingestion_run_id`, and `_record_hash`.
3. **Volume Reconciliation**:
   Reconcile raw object record counts against Bronze, Silver, Gold, and Redshift row counts. Discrepancies must equal the quarantined record count exactly:
   $$\text{Raw Count} = \text{Warehouse Count} + \text{Quarantined Count} + \text{Deduplicated Count}$$

---

## 5. Final Execution Rules

1. **Genuine Upstream Observations Only**: The 5-year solar fleet data lakehouse will store and process genuine observations only.
2. **Preserve Business Logic**: Previously validated medallion business logic (unit conversions, UTC parsing, daily PR formulas, and loss taxonomy) remains 100% unchanged. Only source-adapter inputs and output locations are wired to genuine source paths.
3. **No Synthetic Re-Runs or Data Mixing**: Synthetic benchmarks will not be re-run, no replacement records will be generated, and no benchmark outputs from `scale-tests/` will ever be mixed with genuine data.
4. **Final Redshift Warehouse State**: The Redshift Serverless analytical database will exclusively serve genuine operational, weather, and market data for executive reporting and fleet performance analysis.
