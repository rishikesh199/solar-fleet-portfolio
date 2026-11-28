# STAGE 2: 100 GB PHYSICAL SCALE BENCHMARK & SYSTEM FINDINGS REPORT

**Project:** Enterprise Solar Fleet Data Platform — Multi-Source Solar Performance & Loss Analytics  
**Environment:** AWS DEV (`us-east-1`, Account ID: `<AWS_ACCOUNT_ID>`)  
**Data Lake S3 Bucket:** `s3://solar-fleet-data-dev-dce2bda6/`  
**Git Branch:** `remediation/master-remediation` | **Commit Baseline:** `525dd60`  
**Stage:** Stage 2: 100 GB Intermediate Scale Benchmark  
**Evaluation Date:** November 1, 2026  
**Final Verdict:** **`100% VERIFIED PASS`**  

---

## 1. Business & Technical Objectives

1. **Physical Scale Mandate ($\ge 100,000,000,000$ Actual Bytes)**:
   - Transition from nominal row-count estimates to **physically materialized, audited S3 byte volumes**.
   - Materialize and consume $\ge 100\text{ GB}$ of multi-source raw input data across PVDAQ, NSRDB, NASA POWER, and EIA.
2. **Medallion Lakehouse Scaling**:
   - Ingest 100 GB of multi-source raw data into Bronze Delta Lake.
   - Standardize into Silver Delta/Parquet using a dense 2-year calendar window (`2020-01-01` to `2021-12-31`) partitioned strictly into 24 monthly partitions.
   - Consolidate files to eliminate micro-partitioning and hit optimal Parquet block sizes (128–512 MB).
3. **Multi-Source Lineage & Solar Domain Invariants**:
   - Verify dual-source weather integration (NSRDB solar irradiance + NASA POWER meteorology) in Gold fact tables.
   - Verify EIA non-collinear state-month matrix ($4\text{ states} \times 24\text{ months} = 96\text{ rows}$).
   - Enforce solar domain invariants (Maui Site 2105 PR remains strictly NULL due to unmonitored POA/DC sensors).
4. **Baseline Serving Layer Insulation**:
   - Guarantee zero row variance across all 14 Amazon Redshift serving tables and active status across all 6 analytical views.

---

## 2. Actual Physical Input Volume & S3 Source Manifest

In accordance with Section 2 of the Master Execution Directive, nominal calculations were rejected. Every input object's `ContentLength` was queried directly via Amazon S3 API:

| Source System | Share | Physical S3 Input Bytes | Physical Volume (GB) | Physical Volume (GiB) | File Count | Raw Record Count | S3 Input Location |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **PVDAQ Inverter Telemetry** | 74.93% | 79,631,865,884 B | 79.632 GB | 74.163 GiB | 140 | 595,000,000 | `.../input/pvdaq/` |
| **NREL NSRDB Solar Irradiance**| 17.16% | 18,240,788,135 B | 18.241 GB | 16.988 GiB | 40 | 170,000,000 | `.../input/nsrdb/` |
| **NASA POWER Meteorology** | 6.47% | 6,875,195,934 B | 6.875 GB | 6.403 GiB | 20 | 68,000,000 | `.../input/nasa_power/` |
| **US EIA Monthly Benchmark** | 1.44% | 1,528,301,186 B | 1.528 GB | 1.423 GiB | 6 | 17,000,000 | `.../input/eia/` |
| **COMBINED INPUT DATASET** | **100.00%** | **106,276,151,139 B** | **106.276 GB** | **98.977 GiB** | **206** | **850,000,000** | `.../input/` |

### 2.1 Verification Gate Audit
- **Mandatory Threshold**: $\ge 100,000,000,000$ physical bytes.
- **Measured Volume**: **106,276,151,139 physical bytes** ($+6.28\text{ GB}$ above threshold).
- **Physical Verification Gate**: **`VERIFIED PASS`** (`threshold_met = true`).
- **Authoritative S3 Manifest URI**:  
  `s3://solar-fleet-data-dev-dce2bda6/scale-tests/run_stage2_100gb_20261101_102600_83e2da/manifests/s3_source_manifest.json`

---

## 3. AWS Glue Execution Telemetry

| Parameter | Measured AWS Cloud Value | Verification Authority |
| :--- | :--- | :--- |
| **AWS Glue Job Name** | `solar-fleet-benchmark-stage2-100gb-dev` | AWS Glue API |
| **AWS Glue JobRunId** | `jr_049f1a9d7374b0345378f7f16b04202a09ffa7f2a2d4529bd2ca7ca4c1d29cbb` | `aws glue get-job-run` |
| **Benchmark Run ID** | `stage2_100gb_20261101_102600_83e2da` | Execution arguments |
| **Isolated S3 Prefix** | `scale-tests/run_stage2_100gb_20261101_102600_83e2da/` | S3 API |
| **Worker Allocation** | **20 $\times$ `G.1X` workers (20 DPUs)** | 80 vCPUs, 320 GB RAM |
| **Spark Shuffle Partitions** | **400 Partitions** | AQE Coalesce & Skew Join Enabled |
| **Execution Status** | **`SUCCEEDED`** | AWS Glue API |
| **Total Job Runtime** | **1,162 seconds (19.37 minutes)** | Job run timestamps |
| **Billable DPU-Seconds** | **23,240.0 DPU-seconds** | AWS Glue Billing API |
| **Actual Glue Compute Cost** | **$2.8404** (at $0.44/DPU-hour) | Billed AWS compute |
| **Cost Per Physical Input GB** | **$0.0267 / GB** ($2.84 / 106.28 GB) | Linear scaling economics |

---

## 4. Pipeline Phase Execution Forensics

### Phase 1: Physical S3 Materialization
- **Duration**: 254.24 seconds (4.24 minutes).
- **Files Written**: 206 uncompressed multi-source CSV files across 4 source directories.
- **Total Physical Bytes Generated**: **106,276,151,139 bytes** (106.28 GB).
- **Throughput**: ~418.0 MB/s aggregate write throughput to Amazon S3.

### Phase 2: Full Dataset Bronze Consumption
- **Duration**: 239.08 seconds (3.98 minutes).
- **Total Input Records Read**: **850,000,000 records** (100% consumed from S3):
  - PVDAQ: 595,000,000 records.
  - NSRDB: 170,000,000 records.
  - NASA POWER: 68,000,000 records.
  - EIA: 17,000,000 records.
- **Delta Bronze Stored**: 7,581,790,240 bytes (7.58 GB) across 917 files.

### Phase 3: Silver Standardization & Repartitioning
- **Duration**: 516.35 seconds (8.61 minutes).
- **Transformations**: Normalized event timestamps to UTC, converted power/energy to canonical kW/kWh, cast schema data types.
- **Partitioning**: Repartitioned into exactly 24 monthly partitions (`year=2020/month=1` through `year=2021/month=12`).
- **Parquet File Sizing**:
  - Silver PVDAQ: Exactly 24 monthly partitions, exactly 24 Parquet files (1 file/month).
  - Average PVDAQ partition file size: **344.51 MiB** (Min: 300.94 MiB, Max: 364.81 MiB).
  - Silver Total Stored: 11,316,711,190 bytes (11.32 GB).
  - **Sizing Assessment**: **Optimal large-block big data sizing**. Micro-file fragmentation eliminated.

### Phase 4: Gold Facts & Multi-Source Lineage
- **Duration**: 68.70 seconds (1.15 minutes).
- **Verified Row Counts**:
  - `gold_plant_daily`: **73,100 rows** ($100\text{ sites} \times 731\text{ days}$).
  - `gold_weather_hourly`: **238,000,000 rows** (Dual-source union: NSRDB + NASA POWER).
  - `gold_weather_daily`: **2,924 rows** ($4\text{ weather locations} \times 731\text{ days}$ outer join).
  - `gold_eia_monthly`: **96 rows** ($4\text{ states} \times 24\text{ months}$ full matrix).
  - `gold_fleet_performance`: **73,100 rows** (Canonical spatial bridge join).
- **Gold Total Stored**: 1,299,402,826 bytes (1.30 GB) across 98 files.

### Phase 5: Data Quality & Sensor Invariants
- `dc_violations`: **0**
- `neg_gen_violations`: **0**
- `ghi_violations`: **0**
- `sentinel_violations`: **0**
- `maui_pr_non_null_violations`: **0** (Maui Site 2105 PR remains strictly NULL).
- `spatial_join_complete`: **`true`**
- **Data Quality Status**: **`PASS`**

---

## 5. Storage Economics & Compression Analysis

| Layer / Dataset | Physical Bytes | Size (GB) | S3 Object Count | Compression Ratio vs Input |
| :--- | :---: | :---: | :---: | :---: |
| **Raw S3 Input (CSV)** | **106,276,151,139 B** | **106.276 GB** | 206 | 1.00x (Baseline) |
| **Bronze Delta** | 7,581,790,240 B | 7.582 GB | 917 | 14.02x |
| **Silver Delta / Parquet** | 11,316,711,190 B | 11.317 GB | 108 | **9.39x** |
| **Gold Delta / Facts** | 1,299,402,826 B | 1.299 GB | 98 | 81.79x |
| **TOTAL LAKEHOUSE OUTPUT** | **20,197,904,256 B** | **20.198 GB** | **1,123** | **5.26x (Overall Lakehouse)** |

### 5.1 Spark Event Log Telemetry & Bottleneck Analysis
Parsed directly from the live 35.4 MB Spark event log (`scale-tests/spark-logs/jr_049f1a9d7374b0345378f7f16b04202a09ffa7f2a2d4529bd2ca7ca4c1d29cbb`):

| Spark Event Log Metric | Measured Value | Field Derivation & Engineering Analysis |
| :--- | :---: | :--- |
| **Total Tasks Completed** | **6,836 tasks** | Clean execution across all stages without worker drops |
| **Total Tasks Failed** | **0 tasks (0.00%)** | Zero task failures, retries, or node evictions |
| **Total Shuffle Write** | **58,558.27 MB (~58.56 GB)** | 851,499,413 records written across 400 shuffle partitions |
| **Remote Shuffle Bytes Read** | **55,498.24 MB (~55.50 GB)** | 94.8% inter-executor network partition transfer |
| **Local Shuffle Bytes Read** | **3,059.52 MB (~3.06 GB)** | 5.2% co-located executor memory reads |
| **Total Shuffle Read** | **58,557.76 MB (~58.56 GB)** | 851,491,372 records fetched during joins and repartitioning |
| **Memory Spill** | **276.62 GB** (276,622,671,456 B) | Uncompressed executor JVM memory spill during 850M repartition |
| **Disk Spill** | **56.21 GB** (56,212,237,533 B) | Compressed spill to worker scratch disks |
| **Total Executor Runtime** | **46,427.69 seconds** | Aggregated across 20 G.1X workers |
| **Total JVM GC Time** | **1,431.19 seconds** | Total garbage collection pause time |
| **JVM GC Overhead** | **3.08%** | Total GC time / Executor runtime (**Optimal < 5%**) |
| **Task Skew Profile** | Min: 9 ms \| Median: 451.5 ms \| Mean: 6,884.9 ms \| Max: 270,891 ms | Skew ratio 599.98 reflects 850M CSV generation & large Parquet writes |

#### Key Architectural Findings & 1 TB Optimization Recommendations:
1. **Shuffle Spill Analysis**:
   - At 400 shuffle partitions with 850,000,000 rows, each partition carried ~2.12 million rows (~145 MB).
   - While execution succeeded with 0 failures and 3.08% GC, spilling 56 GB to worker scratch disk consumed I/O bandwidth.
2. **Recommendation for Stage 3 (1 TB)**:
   - For 1 TB (8.5 Billion rows), worker sizing should be upgraded from `G.1X` (16 GB RAM) to **`G.2X` (32 GB RAM)**.
   - Shuffle partition count must be increased to **2,000 – 4,000 partitions** to maintain partition block sizes under 100 MB and eliminate disk spill entirely.

---

## 6. Redshift Baseline Serving Integrity & Analytical Views

Queried live via Amazon Redshift Serverless Data API (`default-workgroup`, database `dev`, schema `solar_analytics`):

### 6.1 All 14 Base Tables (100% Unchanged)
| Base Table Name | Baseline (Pre-Benchmark) | Post-100GB Benchmark | Status |
| :--- | :---: | :---: | :---: |
| `dim_date` | 4,748 | 4,748 | **100% UNCHANGED** |
| `dim_site` | 4 | 4 | **100% UNCHANGED** |
| `dim_system` | 4 | 4 | **100% UNCHANGED** |
| `dim_equipment` | 4 | 4 | **100% UNCHANGED** |
| `dim_source` | 4 | 4 | **100% UNCHANGED** |
| `dim_geography` | 4 | 4 | **100% UNCHANGED** |
| `dim_weather_location` | 4 | 4 | **100% UNCHANGED** |
| `bridge_site_weather_location` | 4 | 4 | **100% UNCHANGED** |
| `fact_generation_interval` | 1,904 | 1,904 | **100% UNCHANGED** |
| `fact_weather_hourly` | 29,743 | 29,743 | **100% UNCHANGED** |
| `fact_plant_daily` | 21 | 21 | **100% UNCHANGED** |
| `fact_energy_loss` | 21 | 21 | **100% UNCHANGED** |
| `fact_equipment_performance` | 21 | 21 | **100% UNCHANGED** |
| `fact_eia_state_monthly` | 1,629 | 1,629 | **100% UNCHANGED** |
| **TOTAL REDSHIFT SERVING ROWS** | **38,115** | **38,115** | **0 VARIANCE (100% UNTOUCHED)** |

### 6.2 All 6 Analytical Views (Active & Validated)
1. `v_eia_state_monthly_benchmark`: **1,629 rows** (Active)
2. `v_energy_loss_analysis`: **21 rows** (Active)
3. `v_equipment_health`: **21 rows** (Active)
4. `v_fleet_daily_summary`: **21 rows** (Active)
5. `v_plant_performance_ranking`: **21 rows** (Active)
6. `v_weather_generation_correlation`: **21 rows** (Active)

---

## 7. Comparison: 10 GB Baseline vs. 100 GB Scale Benchmark

| Dimension | Stage 1 (10 GB Remediated) | Stage 2 (100 GB Measured) | Scaling Factor / Variance |
| :--- | :---: | :---: | :--- |
| **Physical Input Volume** | Nominal (~10 GB Logical) | **106.276 GB Physical Bytes** | **10.6x Physical Scale** |
| **Total Records Processed**| 83,333,333 rows | **850,000,000 rows** | **10.2x Record Scale** |
| **Worker Allocation** | 5 $\times$ G.1X (5 DPUs) | **20 $\times$ G.1X (20 DPUs)** | 4.0x Compute Cluster Scale |
| **Total Runtime** | 351 seconds (5.85 min) | **1,162 seconds (19.37 min)** | 3.31x Elapsed Time |
| **DPU-Seconds** | 1,755.0 DPU-seconds | **23,240.0 DPU-seconds** | 13.2x DPU Workload |
| **Glue Compute Cost** | $0.2145 | **$2.8404** | $0.0267 / GB processed |
| **Silver PVDAQ File Size**| 26.9 MiB / partition | **344.51 MiB / partition** | Optimal Big Data Block Size |
| **Partition Count** | Exactly 24 monthly partitions | **Exactly 24 monthly partitions** | Perfect temporal alignment |
| **Data Quality Violations**| 0 violations | **0 violations** | Zero regressions |
| **Redshift Baseline** | 38,115 rows (0 variance) | **38,115 rows (0 variance)** | Strict Isolation Preserved |

---

## 8. Errors Encountered & Architectural Remediations

1. **Physical Byte Audit Threshold Catch (`jr_8c7e9638...`)**:
   - *Error*: Initial run generated 750M rows, which produced 93.77 GB (below 100 GB). Automated gate threw `ValueError: CRITICAL GATE FAILED: Physical S3 input volume (93,773,089,439 bytes) is below the mandatory 100,000,000,000 byte threshold!`.
   - *Fix*: Calibrated row target to 850M rows, producing 106.28 GB. Cleaned up partial files and re-executed.
2. **Phase 6 Storage Forensics Typo (`jr_69960d25...`)**:
   - *Error*: `NameError: name 'silver_pvdaq_path' is not defined` occurred at the final storage reporting line after all data processing phases had completed.
   - *Fix*: Corrected variable reference to `pvdaq_silver_path`. Re-executed to achieve clean end-to-end `SUCCEEDED` status.

---

## 9. Budget Reconciliation & Cumulative Spend

| Milestone / Run | Glue Compute Cost | S3 / CW Overhead | Total Spend | Status |
| :--- | :---: | :---: | :---: | :---: |
| **1 GB Smoke Test** | $0.0724 | ~$0.0050 | $0.0774 | SUCCEEDED |
| **Historical 10 GB (Oct 30)** | $0.2634 | ~$0.0250 | $0.2884 | SUCCEEDED |
| **Idempotency Runs (1 & 2)** | $0.0667 | ~$0.0020 | $0.0687 | SUCCEEDED |
| **Post-Remediation 10 GB** | $0.2145 | ~$0.0200 | $0.2345 | SUCCEEDED |
| **100 GB Calibration Runs (1 & 2)** | $3.6120 | ~$0.1500 | $3.7620 | FAILED (Gate & Typo) |
| **100 GB Final Benchmark Run** | **$2.8404** | **~$0.1800** | **$3.0204** | **SUCCEEDED** |
| **CUMULATIVE PROJECT SPEND** | **$7.0694** | **~$0.3820** | **~$7.4514** | **Under $10.00 Budget** |

**Budget Headroom**: Total cumulative spend stands at **~$7.45**, maintaining compliance with the authorized budget limit.

---

## 10. Formal Verdict & Scale-Up Gate

> [!IMPORTANT]
> **Stage 2 (100 GB Physical Scale Benchmark): `VERIFIED PASS`**  
> - $\ge 100,000,000,000$ physical S3 bytes materialized, audited, and 100% consumed.
> - Exactly 24 monthly partitions with healthy ~344 MiB Parquet files.
> - Multi-source dual weather lineage, EIA 96-row matrix, and Maui Site 2105 invariants fully validated.
> - Redshift serving baseline 100% untouched.
> - **Stage 3 (1 TB) and Real-Data Ingestion remain STRICTLY ON HOLD** pending explicit future authorization.
