# Enterprise Solar Fleet Data Lakehouse — Engineering Portfolio & Production Evidence Showcase

> **Role Focus:** Senior AWS Data Engineer • Lakehouse Architect • DevSecOps Engineer  
> **Core Stack:** AWS (S3, Glue 4.0 PySpark, Lambda, Step Functions, EventBridge, DynamoDB, Redshift Serverless, Athena, Lake Formation, KMS, Secrets Manager, CloudWatch, SNS, CodeBuild, Budgets) • Delta Lake • Terraform (14 Modules) • Docker • GitHub Actions (Gitleaks + Trivy) • Pytest • Power BI

---

## Start Here — Low-Level End-to-End Architecture & Live CI/CD Proof

### 0.1 Low-Level End-to-End Platform Architecture & Execution Flow (100% Source-Grounded)
Complete source-grounded flow from **Terraform IaC** and **GitHub Actions CI/CD** (showing where `cd.yml` updates 14 Glue scripts + `glue_package.zip` in `s3://solar-fleet-data-prod-213d3bb7/scripts/glue/` and 5 Lambdas, plus **EventBridge Auto Trigger** vs **Step Functions Manual Trigger**) through **Bronze → Silver → DQ → Gold → Redshift & Power BI**:

![Low-Level End-to-End Platform Architecture](./low_level_e2e_architecture.png)

### 0.2 GitHub Actions CI (`ci.yml` — 8/8 Gates Passed) & CD (`cd.yml` — S3 + Lambda Rollout)
Every commit to `main` passes **8/8 automated CI checks** (Gitleaks secret scan, Trivy IaC scan, Python packaging & Pytest, Glue 4.0 Docker container test gate, Bandit SAST + `pip-audit`, and 4 Terraform validations). When **CD (`cd.yml`)** runs, it verifies CI passed on that exact commit SHA, updates `s3://solar-fleet-data-prod-213d3bb7/scripts/glue/` and all 5 Lambdas, and runs `api_preflight` (`ALL_PASSED`). **CD does not auto-start Glue jobs**; run them automatically via EventBridge (`cron(0 6 * * ? *)`, `execution_mode = "standard"`) or manually in Step Functions (`solar-fleet-pipeline-prod`, `execution_mode = "incremental"`).

![GitHub Actions CI 8 of 8 Passed](./cicd_ci_8_of_8_passed.jpg)

![GitHub Actions CD Deploy Succeeded](./cicd_cd_deploy_succeeded.png)

---

## Executive Summary & Business Problem

### The Business Challenge
A utility-scale **Solar Fleet Operator** managing solar farms and commercial rooftop installations across North America faced critical operational bottlenecks (`docs/business_problem.md`):
- **Siloed Telemetry:** Solar inverter telemetry, SCADA sensors, satellite irradiance feeds, weather data, and grid pricing lived in disconnected systems.
- **Vendor Schema Drift & Bad Readings:** Upstream field renames broke brittle ingestion pipelines, while negative irradiance values, duplicate intervals, and efficiency spikes (>100%) polluted downstream reporting.
- **Slow Manual Reporting & Reactive O&M:** Performance engineers spent weeks stitching monthly reports manually instead of catching inverter curtailment, soiling losses, or thermal derating early.

### The Engineered Solution
I designed and built an **automated, idempotent, serverless AWS Medallion Lakehouse** that:
1. Centralizes **4 real public energy & meteorological APIs** (NREL PVDAQ, NREL NSRDB, NASA POWER, US EIA v2) via parameterized AWS Lambda extractors with exponential backoff, jitter, SSRF checks, and DynamoDB watermark control.
2. Processes telemetry through **Bronze $\rightarrow$ Silver $\rightarrow$ Gold** Delta Lake layers on **AWS Glue 4.0 (PySpark)** with schema-drift protection, UTC normalization, unit standardization, window deduplication, S3 Quarantine DLQ isolation, and **SCD Type 2** dimensional modeling.
3. Serves a **15-table, 8-view Star Schema** in **Amazon Redshift Serverless** & **Amazon Athena** for sub-3-second BI analytics.
4. Proved scalability at **1.026 TB (8.2 Billion rows)** in a live AWS Glue 4.0 benchmark (**32,503 Spark tasks, 0 failures**).

> **Privacy Notice:** All AWS Console screenshots included in this portfolio have been audited and sanitized (`Linkdin/` directory) to redact AWS Account IDs and personal console usernames while keeping original files in `Images/` unchanged.

---

## Chapter 1 — End-to-End Architecture & Orchestration Blueprint

### 1.1 Step-by-Step Sequential Platform Flow (CI/CD to BI)
Every commit passes through automated DevSecOps scanning (`Gitleaks` + `Trivy`), Dockerized Glue 4.0 validation, and 14 modular Terraform modules before Step Functions orchestrates the full daily/incremental data flow.

![Clean Step-by-Step End-to-End Flow](./08_clean_white_step_flow.png)

---

### 1.2 Master DevSecOps, Security & AWS Architecture
Full view of how GitHub Actions CI/CD, Docker (`Dockerfile.glue`), AWS CodeBuild, Terraform IaC (14 modules), 6 least-privilege IAM roles, KMS CMK encryption, Secrets Manager, DynamoDB, S3 Medallion layers, Glue Data Catalog, Lake Formation, Redshift Serverless, CloudWatch, SNS, and AWS Budgets work together.

![Master End-to-End Architecture](./01_master_end_to_end_architecture.png)

---

### 1.3 High-Level AWS Lakehouse Overview
Logical separation across External Data Sources, Serverless Ingestion, S3 Medallion Storage (`raw/`, `bronze/`, `silver/`, `gold/`, `quarantine/`), PySpark Processing & Governance, Serving (`Redshift Serverless` + `Power BI`), and Cross-Cutting Operations.

![Enterprise Architecture Overview](./02_enterprise_architecture_overview.jpg)

![AWS Platform Reference Architecture](./aws_platform_architecture.jpg)

---

### 1.4 Live AWS Step Functions End-to-End DAG
Real AWS Step Functions state machine (`solar-fleet-pipeline-prod`) orchestrating 23+ transitions: `ValidateConfig` $\rightarrow$ Parallel `APIIngestion` $\rightarrow$ Parallel `BronzeProcessing` $\rightarrow$ `SilverStandardize` $\rightarrow$ `SilverDeduplicate` $\rightarrow$ `SilverEnrich` $\rightarrow$ `RunMultiSourceDataQuality` $\rightarrow$ `RunDataQuality` $\rightarrow$ `GoldDimensions` $\rightarrow$ `GoldGeneration` $\rightarrow$ Parallel `GoldDependentFacts` (`GoldEnergyLoss` + `GoldDailyMetrics`) $\rightarrow$ `RedshiftLoad` $\rightarrow$ `PostValidation` $\rightarrow$ `NotifySuccess` (with automatic `ClassifyDQFailure` routing to SNS alerts).

![Step Functions End-to-End DAG](./03_step_functions_e2e_dag.png)

![Production Step Functions All-Green Graph](./sfn_execution_graph.png)

![Step Functions 3-Run Recovery Progression](./SS-02_step_functions_3runs_recovery_progression.png)

---

### 1.5 Detailed Glue ETL & Failure Classification Topology
Granular orchestration graph highlighting parallel Bronze ingestion, multi-source Silver quality checks, Gold fact/dimension dependencies, and classified SNS alerting (`DQTechnicalFailureAlert`, `QuarantineAlert`, `FailureAlert`).

![Glue Flow Diagram](./Glue_flow-Diagram.png)

---

## Chapter 2 — Security, IAM Roles & S3 Lakehouse Storage

### 2.1 Least-Privilege IAM Execution Role & Trust Policy
**Source Evidence:** `MAN-P1-08` | Platform roles (`lambda-execution`, `glue-execution`, `stepfunctions`, `redshift`, `codebuild`, `lakeformation-admin`) enforce strict service-scoped trust policies (`sts:AssumeRole` limited to `glue.amazonaws.com`) and resource-scoped permissions alongside customer-managed AWS KMS encryption (`alias/solar-fleet-key-prod`). *(Account ID redacted)*

![IAM Glue Execution Role](./MAN-P1-08_iam_execution_roles.png)

![IAM Least Privilege and KMS CMK Policies](./P1_09_iam_kms_policies.png)

---

### 2.2 S3 Data Lake Bucket Security Perimeter
**Source Evidence:** `EVID-P1-01` | Production Data Lake bucket (`solar-fleet-data-prod-213d3bb7`) configured with **SSE-KMS CMK encryption**, **Bucket Versioning Enabled**, and **All 4 Public Access Block protections active**. *(Sensitive bucket strings redacted)*

![S3 Bucket Overview](./MAN-P1-01_s3_bucket_overview.png)

---

### 2.3 S3 Medallion Prefix Topology
**Source Evidence:** `SS-09` | Structured lakehouse directory layout inside `solar-fleet-data-prod-213d3bb7`: `raw/`, `bronze/`, `silver/`, `gold/`, `quarantine/` (DLQ isolation), `lineage/` (provenance), `audit/`, `builds/`, `canary_sandbox/`, and `scripts/`.

![S3 Medallion Lakehouse Overview](./SS-09_s3_medallion_buckets_overview.png)

---

## Chapter 3 — Serverless Ingestion, Watermarks & Scheduling

### 3.1 Amazon DynamoDB Ingestion Control & Stale-Lease Recovery
**Source Evidence:** `EVID-P1-02` & `INC-11` | `solar-fleet-ingestion-control-prod` manages incremental high-watermarks (`2026-11-16` for PVDAQ/NASA, `2026-10` for EIA) and idempotent run leases. After resolving **INC-11** (`ConcurrencyLockException` from crashed runs via `is_run_stale(timeout_hours=2)` in `glue/utils/control_table.py`), live table scan confirms `COMPLETED` state and 0 stuck leases. *(Console header redacted)*

![DynamoDB Ingestion Control Table](./MAN-P1-02_dynamodb_control_table.png)

---

### 3.2 Amazon EventBridge Automated Schedules
**Source Evidence:** `EVID-P1-08` | Production schedule (`solar-fleet-daily-pipeline-prod`) automates daily ingestion triggers (`00:30 UTC`) alongside weekly Glue/Delta maintenance schedules. *(Rule & bus ARNs redacted)*

![EventBridge Production Schedule](./MAN-P1-07_eventbridge_schedules.png)

---

## Chapter 4 — Medallion Lakehouse, PySpark Jobs & Real Incident Forensics

### 4.1 AWS Glue 4.0 ETL Jobs Inventory
**Source Evidence:** `EVID-P1-03` | All **14 production Glue 4.0 jobs** (`01_bronze_*` through `12_publish_redshift`, `dq_runner`, and `maintenance`) deployed with Spark 3.3.0, Delta Lake 2.2.0, and Python 3.10.

![Glue 4.0 Jobs Inventory](./MAN-P1-03_glue_jobs_list.png)

![All 34 Glue Jobs Inventory Across Environments](./SS-17_glue_jobs_inventory_34.png)

---

### 4.2 AWS Glue Data Catalog Schemas
**Source Evidence:** `EVID-P1-04` | Centralized metadata registry across `solar_bronze_prod`, `solar_silver_prod`, `solar_gold_prod`, `solar_ops_prod`, and `solar_fleet_prod` (27 registered tables spanning Bronze, Silver Delta, Gold Delta, and Published Parquet). *(Catalog IDs redacted)*

![Glue Data Catalog Databases](./MAN-P1-04_glue_data_catalog.png)

---

### 4.3 Incident Spotlight (`INC-05/07`): Fixing Spark 3.3 Delta `replaceWhere` ClassCastException
**The Problem:** During recovery run `recovery-01`, Job 10 (`10_gold_energy_loss.py`) crashed with `DeleteFromTable cannot be cast to DeleteCommand` because Spark 3.3 Catalyst optimizer fails on dynamic-partition Delta `replaceWhere`.  
**The Fix:** Replaced `replaceWhere` with atomic, partition-scoped `DeltaTable.merge()` (`whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()`).  
**Result:** Succeeded in **124 seconds**, writing 1,798 validated daily loss classifications cleanly.

![Glue Job 10 Delta MERGE Fix](./MAN-P2-01_glue10_job_run_success.png)

![CloudWatch Stack Trace of Spark 3.3 replaceWhere ClassCastException](./SS-15_cloudwatch_glue10_classcastexception_trace.png)

#### Exact Code Diff (`replaceWhere` $\rightarrow$ `DeltaTable.merge()`)
Visual diff showing how dynamic-partition `replaceWhere` was replaced with atomic `DeltaTable.merge()` in `10_gold_energy_loss.py` so Spark 3.3 Catalyst no longer hits `ClassCastException`.

![Code Diff replaceWhere vs Delta MERGE](./SS-16_code_diff_replaceWhere_vs_delta_merge.png)

---

### 4.4 Quarantine DLQ & Corrupt Record Isolation (`P3-11`)
**Source Evidence:** `P3-11` | Bad/duplicate records caught by `06_silver_deduplicate.py` and `dq_runner.py` are cleanly routed to S3 `quarantine/` rather than failing silently or polluting Gold tables—verified with zero corrupt objects leaking into Gold.

![Quarantine DLQ Verification](./P3_11_quarantine_dlq_pass.png)

---

### 4.5 Glue Monitoring Dashboard — Full Recovery Verification
**Source Evidence:** `SS-11` | Chronological AWS Glue Job Run monitoring showing end-to-end production recovery across Bronze (`04_bronze_eia`), Silver (`05`–`07`), `dq_runner`, Gold (`08`–`11`), and `12_publish_redshift` — all finishing `Succeeded` cleanly.

![Glue Monitoring Dashboard Recovery](./SS-11_glue_monitoring_dashboard_recovery02.png)

---

## Chapter 5 — 1 TB (8.2 Billion Rows) Physical Scale Benchmark

To prove enterprise scalability beyond small dev samples, I executed **Stage 3: 1 TB Physical Scale Benchmark** (`solar-fleet-benchmark-stage3-1tb-dev`) processing **1,026.072 GB (2,850 raw CSV files / 8,200,000,000 rows)** across Bronze, Silver, and Gold Delta tables (`docs/scale_validation/1TB/1TB_SCALE_BENCHMARK_AND_FINDINGS.md`):

### 5.1 Glue 4.0 Job Run Summary (50 × G.2X Workers = 100 DPUs)
- **Status:** `Succeeded` in **53 minutes 15 seconds** (under 65-min circuit breaker)
- **Compute Cost:** **88.75 DPU-Hours (319,500 DPU-s)** = **$39.05 total compute cost**

![Glue 1TB 50 Workers Summary](./SS-07_glue_job_run_1tb_50_workers_summary.png)

---

### 5.2 Apache Spark UI — 784 Cores, 32,503 Tasks, 0 Failures
- **Executors:** **50 Active Executors (784 Cores, 591.2 GiB Memory)**
- **Throughput:** **1.1 TiB Input**, **502.4 GiB Shuffle Read**, **492.3 GiB Shuffle Write**
- **Reliability:** **32,503 / 32,503 tasks completed with 0 failures (0.0% failure rate)**, and Silver PVDAQ compacted cleanly to **237.27 MiB avg file size**.

![Spark UI 1TB 32503 Tasks Zero Failures](./SS-08_spark_ui_1tb_32503_tasks_zero_failures.png)

---

### 5.3 Spark Shuffle & Disk Spill Optimization (`INC-03` & Stage 2)
- **Before (`SS-04`):** `SortMergeJoin` in `07_silver_enrich.py` caused a **14.8 GB shuffle bottleneck** (24m 42s runtime).
- **After (`SS-05`):** Adding `F.broadcast()` hints on dimension tables eliminated shuffle to **0.0 GB** and cut runtime to **4m 18s (5.7x faster)**.
- **Disk Spill Tuning (`SS-06`):** Diagnosed **56 GB disk spill** during 100 GB Stage 2 tuning and resolved it via AQE partition tuning (`G.2X` workers + `spark.sql.shuffle.partitions`).

![Spark UI 14GB Shuffle Bottleneck](./SS-04_spark_ui_stage1_14gb_shuffle_bottleneck.png)

![Spark UI Broadcast Join Fix](./SS-05_spark_ui_stage2_broadcast_join_fix.png)

![Spark UI 56GB Disk Spill](./SS-06_spark_ui_stage2_56gb_disk_spill.png)

### 5.4 Multi-Stage Scale Progression (10 GB → 100 GB → 1.026 TB Delta Commits)
Visual proof across Stage 1 (`10 GB` small-file compaction), Stage 2 (`100 GB` Bronze/Silver Delta validation), Stage 3 (`1.026 TB` / `2,850` raw CSVs), and `_delta_log` ACID transaction manifests:

![10GB Stage 1 Small Files](./SS-10_s3_10gb_stage1_small_files.png)

![100GB Stage 2 Input and Silver](./SS-12_s3_100gb_stage2_input_and_silver.png)

![1TB Stage 3 Input 2850 CSVs](./SS-13_s3_1tb_stage3_input_2850_csvs.png)

![1TB Manifest and Delta Log](./SS-14_s3_1tb_manifest_and_delta_log.png)

---

## Chapter 6 — Cloud Data Warehouse, Star Schema & SQL Serving

### 6.1 Amazon Redshift Serverless Workgroup Configuration
**Source Evidence:** `EVID-P1-06` | `solar-fleet-pro-workspace` & `solar-fleet-prod` workgroup (`Available`, 8 RPU base capacity with 5-minute auto-pause FinOps guardrail) storing credentials in AWS Secrets Manager. *(ARNs redacted)*

![Redshift Serverless Workgroup](./MAN-P1-06_redshift_serverless.png)

---

### 6.2 Star Schema & Least-Privilege RBAC (`solar_analytics`)
**Source Evidence:** `EVID-P1-07` | Full Star Schema containing **15 physical tables** (`dim_date`, `dim_site` SCD2, `dim_equipment`, `dim_geography`, `dim_source`, `dim_system`, `dim_weather_location`, `bridge_site_weather_location`, `fact_generation_interval`, `fact_plant_daily`, `fact_energy_loss`, `fact_equipment_performance`, `fact_weather_hourly`, `fact_eia_state_monthly`, `fact_utility_rates_monthly`) and **8 analytical views**, secured with granular `GRANT USAGE` / `GRANT SELECT` statements for `solar_prod_app`.

![Redshift Star Schema Hierarchy](./06_redshift_serverless_star_schema.png)

---

### 6.3 Live Redshift Row Count Parity Verification
**Source Evidence:** `EVID-P3-08` | Live SQL query in Redshift Query Editor v2 confirming **3,419,153 rows** in `fact_generation_interval`, **20,471 rows** in `fact_equipment_performance`, **1,798 site-days** in `fact_plant_daily` & `fact_energy_loss`, and **3,502,732 total rows** across the 15 analytical tables. *(Console header redacted)*

![Redshift Row Counts Query](./MAN-P3-02_redshift_row_counts.png)

---

### 6.4 Amazon Athena Serverless SQL Serving & Catalog Validation
**Source Evidence:** `EVID-P1-05` & `EVID-P3-09` | Direct serverless SQL querying over `solar_fleet_prod` / `solar_gold_prod` (`SHOW TABLES` returning all 15 Gold tables + `lineage_bridge` in 269 ms, and `SELECT count(*) FROM pub_fact_plant_daily` returning 1,798 site-days in 1.42 s).

![Athena Workgroup](./MAN-P1-05_athena_workgroup.png)

![Athena Query Results](./MAN-P3-03_athena_query_results.png)

---

## Chapter 7 — CI/CD Container Validation, Observability & Engineering Challenges

### 7.1 AWS CodeBuild Build #5 — In-Cloud Glue 4.0 Validation (`INC-10`)
**The Challenge (`INC-10`):** Build #4 failed when monolithic Trivy exited with code 2 over 14 upstream AWS-managed Amazon Linux 2 OS CVEs (`glibc`, `systemd`, `curl`) despite zero vulnerabilities in Solar Fleet application code.  
**The Fix:** Refactored `verify_glue_docker_runtime.py` & `buildspec.yml` to enforce strict **0 HIGH / 0 CRITICAL CVEs** on `/home/glue_user/app_venv` and application code while documenting upstream OS packages transparently.  
**Result:** CodeBuild Build #5 **SUCCEEDED**, passing 165 in-container unit tests + 15 enterprise acceptance tests inside the pinned Glue 4.0 Docker runtime. *(Build ARN redacted)*

![CodeBuild Build 5 Success](./MAN-P2-02_codebuild_build5_success.png)

---

### 7.2 Amazon CloudWatch Alarms & Proactive Monitoring
**Source Evidence:** `EVID-P1-10` | 8 active CloudWatch Metric Alarms guarding Step Functions failures (`ExecutionsFailed > 0`), Lambda errors (`Errors > 3`), and API Lambda throttling (`Throttles > 0`), wired to Amazon SNS email alerts and backed by a strict **$50.00 AWS Budgets cap**.

![CloudWatch Alarms](./MAN-P1-09_cloudwatch_alarms.png)

![CloudWatch Monitoring and AWS Budgets](./P1_10_cloudwatch_budgets.png)

---

### 7.3 Automated Pytest Suite (219+ Unit Tests) & AWS Budgets FinOps Guardrail
- **Automated Unit & Contract Tests (`SS-19`):** Full `pytest` verification covering Lambda extractors, DynamoDB lease recovery, schema drift checks, and PySpark transformations.
- **FinOps Cost Guardrail (`SS-20`):** Proactive AWS Budgets alert protecting the account from unexpected Glue/Redshift spend alongside Redshift 5-minute auto-pause and S3 version cleanup.

![Pytest 219 Unit Tests Passed](./SS-19_pytest_219_unit_tests_passed.png)

![AWS Budgets Alarm](./SS-20_aws_budgets_54_dollar_alarm.png)

---

## Chapter 8 — Summary of Verified Engineering Challenges & Resolutions

| Incident | Symptom | Root Cause | Verified Resolution & Impact |
|---|---|---|---|
| **INC-01** | SFN `GoldEnergyLoss` rejected `--target_date_key` | Unquoted integer `$.date_key` passed to Glue CLI | Used `States.Format` string conversion in Step Functions ASL |
| **INC-03** | Job 07 `SortMergeJoin` spiked **14.8 GB shuffle** (24m 42s) | Dimensional tables lacked broadcast hints | Wrapped dims in `F.broadcast()` $\rightarrow$ **4m 18s (5.7x faster) & 0.0 GB shuffle** |
| **INC-05/07** | Spark 3.3 `replaceWhere` threw `ClassCastException` | Catalyst failed dynamic partition `DeleteFromTable` cast | Replaced with atomic `DeltaTable.merge()` in Job 10 (124s pass) |
| **INC-08** | Maui Site 2105 showed 400% availability / null PR | Mixed inverter/meter sensors & missing pyranometer | Segregated sensor types & clamped PR to $[0.0, 1.20]$ |
| **INC-09** | Redshift permission denied & Spectrum ordinal mismatch | Missing RBAC grants & column order drift | Applied granular `sql/grants.sql` & deterministic column ordering |
| **INC-10** | CodeBuild Build #4 failed on Trivy exit code 2 | 14 unfixable upstream AWS AL2 OS CVEs | Split app-layer gate (**0 HIGH/CRITICAL**) from vendor AL2 OS reporting |
| **INC-11** | Crashed runs caused `ConcurrencyLockException` | Missing stale-lease TTL in DynamoDB control table | Added `is_run_stale(timeout_hours=2)` auto-expiry (`MAX_LEASE_SECONDS=7200`) |
| **FinOps** | Dev scale tests left 2.69 TB non-current S3 versions | 105,871 orphaned S3 versions/delete markers | Executed `purge_scale_test_versions.py` freeing **2.69 TB (~$62/mo saved)** |
