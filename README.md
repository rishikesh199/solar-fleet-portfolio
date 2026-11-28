# Enterprise Solar Fleet Data Platform

[![AWS](https://img.shields.io/badge/AWS-%23FF9900.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/)
[![Terraform](https://img.shields.io/badge/terraform-%235835CC.svg?style=for-the-badge&logo=terraform&logoColor=white)](https://www.terraform.io/)
[![Apache Spark](https://img.shields.io/badge/apache%20spark-%23E25A1C.svg?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/delta%20lake-%2300BCD4.svg?style=for-the-badge&logo=databricks&logoColor=white)](https://delta.io/)
[![Python](https://img.shields.io/badge/python%203.11-3670A0.svg?style=for-the-badge&logo=python&logoColor=ffdd54)](https://www.python.org/)
[![Docker](https://img.shields.io/badge/docker-2496ED.svg?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![GitHub Actions](https://img.shields.io/badge/github%20actions-2088FF.svg?style=for-the-badge&logo=githubactions&logoColor=white)](https://github.com/features/actions)
[![Tests](https://img.shields.io/badge/tests-219%20passed-brightgreen?style=for-the-badge&logo=pytest&logoColor=white)](prod-code/tests/)
[![CI Gates](https://img.shields.io/badge/CI%20Gates-8%2F8%20passed-success?style=for-the-badge&logo=github&logoColor=white)](.github/workflows/ci.yml)

[![Amazon S3](https://img.shields.io/badge/Amazon%20S3-569A31.svg?style=for-the-badge&logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![AWS Glue 4.0](https://img.shields.io/badge/AWS%20Glue%204.0-8C4FFF.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/glue/)
[![AWS Lambda](https://img.shields.io/badge/AWS%20Lambda-FF9900.svg?style=for-the-badge&logo=awslambda&logoColor=white)](https://aws.amazon.com/lambda/)
[![Step Functions](https://img.shields.io/badge/Step%20Functions-E7157B.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/step-functions/)
[![EventBridge](https://img.shields.io/badge/EventBridge-FF4F8B.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/eventbridge/)
[![DynamoDB](https://img.shields.io/badge/DynamoDB-4053D6.svg?style=for-the-badge&logo=amazondynamodb&logoColor=white)](https://aws.amazon.com/dynamodb/)
[![Redshift Serverless](https://img.shields.io/badge/Redshift%20Serverless-8C4FFF.svg?style=for-the-badge&logo=amazonredshift&logoColor=white)](https://aws.amazon.com/redshift/)
[![Amazon Athena](https://img.shields.io/badge/Amazon%20Athena-232F3E.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/athena/)

[![AWS KMS](https://img.shields.io/badge/AWS%20KMS-DD344C.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/kms/)
[![Lake Formation](https://img.shields.io/badge/Lake%20Formation-3F8624.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/lake-formation/)
[![CloudWatch](https://img.shields.io/badge/CloudWatch-FF4F8B.svg?style=for-the-badge&logo=amazoncloudwatch&logoColor=white)](https://aws.amazon.com/cloudwatch/)
[![Amazon SNS](https://img.shields.io/badge/Amazon%20SNS-D93F87.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/sns/)
[![AWS CodeBuild](https://img.shields.io/badge/CodeBuild-2E73B8.svg?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/codebuild/)
[![Trivy](https://img.shields.io/badge/Trivy-1904DA.svg?style=for-the-badge&logo=aquasecurity&logoColor=white)](https://trivy.dev/)
[![Gitleaks](https://img.shields.io/badge/Gitleaks-0F172A.svg?style=for-the-badge&logo=git&logoColor=white)](https://gitleaks.io/)
[![Power BI](https://img.shields.io/badge/Power%20BI-F2C811.svg?style=for-the-badge&logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)

> **Multi-Source Solar Performance & Loss Analytics Platform**  
> A production-grade, enterprise lakehouse data platform engineering implementation for utility-scale solar fleet operations using real public energy datasets, public REST APIs, AWS serverless infrastructure, and Delta Lake.

---

## 1. End-to-End Platform Architecture & Live CI/CD Verification

> **Portfolio & Evidence Showcase:** Explore the full storytelling walkthrough in [Linkdin/SOLAR_FLEET_PORTFOLIO_SHOWCASE.md](Linkdin/SOLAR_FLEET_PORTFOLIO_SHOWCASE.md) or download the HD PDF deck at [Linkdin/Solar_Fleet_Enterprise_Lakehouse_Portfolio.pdf](Linkdin/Solar_Fleet_Enterprise_Lakehouse_Portfolio.pdf).

### Low-Level End-to-End Platform Architecture & Execution Flow (100% Source-Grounded)
From Terraform IaC & GitHub Actions CI/CD (showing exact post-CD S3 `scripts/glue/` & Lambda targets, plus EventBridge Auto Trigger vs Step Functions Manual Trigger) through Lambda Ingestion, Glue 4.0 Medallion Delta Lakehouse, DQ Quarantine, Redshift Serverless, and Power BI:

**Part 1 — Terraform IaC, CI/CD Code Deployment Targets, Auto vs Manual Triggers & Lambda Ingestion:**
![Low-Level Architecture Part 1 - CI/CD and Triggers](Linkdin/low_level_part1_cicd_triggers.png)

**Part 2 — Glue 4.0 Medallion Lakehouse (Bronze -> Silver/DQ -> Gold -> Redshift Serverless & SNS Alerting):**
![Low-Level Architecture Part 2 - Medallion and Serving](Linkdin/low_level_part2_medallion_serving.png)

### Live GitHub Actions CI/CD Verification (8/8 CI Gates & Production CD)
Every push to `main` passes **8/8 automated CI gates** (Gitleaks secret scan, Trivy IaC scan, Python build & Pytest, Glue 4.0 Docker container tests, Bandit SAST + `pip-audit`, and 4 Terraform matrix validations), followed by **Continuous Deployment (`cd.yml`)** staging Glue scripts to KMS-encrypted S3 (`s3://solar-fleet-data-prod-213d3bb7/scripts/glue/`), updating all 5 AWS Lambda functions, and running `solar-fleet-config-validator-prod` preflight checks:

| Continuous Integration (`ci.yml` — 8/8 Jobs Passed) | Continuous Deployment (`cd.yml` — S3 + Lambda Rollout) |
| :---: | :---: |
| ![GitHub Actions CI 8 of 8 Passed](Linkdin/cicd_ci_8_of_8_passed.jpg) | ![GitHub Actions CD Deploy Succeeded](Linkdin/cicd_cd_deploy_succeeded.png) |

### Step-by-Step Platform Execution Flow (DevSecOps to BI)
![Clean Step-by-Step End-to-End Flow](Linkdin/08_clean_white_step_flow.png)

### Master End-to-End DevSecOps, IAM & Lakehouse Blueprint
![Master End-to-End Architecture](Linkdin/01_master_end_to_end_architecture.png)

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'background': '#FFFFFF', 'primaryColor': '#FFFFFF', 'primaryBorderColor': '#64748B', 'lineColor': '#334155' }}}%%
flowchart TB
    subgraph STEP1["STEP 1 — CI/CD, Security Scanning & Docker Validation"]
        direction LR
        A1["GitHub Push / PR"] --> A2["Gitleaks<br/>Secret Leak Scan"] --> A3["Trivy IaC<br/>Terraform Scan"] --> A4["Docker Glue 4.0 +<br/>Pytest Suite"] --> A5["AWS CodeBuild<br/>buildspec.yml"]
    end
    subgraph STEP2["STEP 2 — Infrastructure & Security Foundation (Terraform — 14 Modules)"]
        direction LR
        B1["Terraform Apply<br/>S3 Remote State"] --> B2["6 Least-Privilege<br/>IAM Roles"] --> B3["AWS KMS CMK +<br/>Secrets Manager"] --> B4["S3, DynamoDB, Glue,<br/>Redshift, SFN, SNS"]
    end
    subgraph STEP3["STEP 3 — Automated Triggers & Orchestration"]
        direction LR
        C1["Amazon EventBridge<br/>Daily & Hourly Schedule"] --> C2["AWS Step Functions (23+ Transitions)<br/>ValidateConfig ➔ Parallel DAG ➔ Retries"]
    end
    subgraph STEP4["STEP 4 — Serverless Ingestion & Watermark Control"]
        direction LR
        D1["4 External APIs<br/>PVDAQ, NSRDB, NASA, EIA"] --> D2["5 AWS Lambdas<br/>Python 3.11 Extractors"] --> D3["Amazon DynamoDB<br/>ingestion-control & audit-log"] --> D4["Amazon S3 (raw/)<br/>KMS-Encrypted Landing"]
    end
    subgraph STEP5["STEP 5 — Medallion Lakehouse (S3 + Glue 4.0 PySpark + Delta Lake)"]
        direction LR
        E1["Bronze (4 Jobs)<br/>Raw Delta Ingestion"] --> E2["Silver (3 Jobs)<br/>Standardize, Dedup, Enrich"] --> E3["Gold (4 Jobs)<br/>SCD2, Gen, Loss, Daily KPIs"] --> E4["DQ & DLQ Gate<br/>dq_runner + Quarantine"]
    end
    subgraph STEP6["STEP 6 — Governance, Warehouse & BI Serving"]
        direction LR
        F1["Glue Data Catalog +<br/>Lake Formation RBAC"] --> F2["12_publish_redshift<br/>Stage & Swap"] --> F3["Redshift Serverless<br/>15 Tables & 8 Views"] --> F4["Power BI Analytics<br/>Fleet PR, Loss & Revenue"]
    end
    subgraph STEP7["STEP 7 — Monitoring, Alerting & Cost Guardrails"]
        direction LR
        G1["Amazon CloudWatch<br/>Logs, Alarms & Dashboard"] --- G2["Amazon SNS<br/>Success, DQ, Quarantine Alerts"] --- G3["AWS Budgets<br/>Cost Guardrails"]
    end
    STEP1 ==> STEP2 ==> STEP3 ==> STEP4 ==> STEP5 ==> STEP6 ==> STEP7
```

### Live AWS Step Functions End-to-End DAG
![Step Functions End-to-End DAG](Linkdin/03_step_functions_e2e_dag.png)

### High-Level Data Flow
1. **API Ingestion & Landing**: EventBridge Scheduler triggers AWS Step Functions. Parameterized AWS Lambda functions extract data with exponential backoff, jitter, and HTTP 429 rate-limit handling into the S3 Data Lake `raw/` prefix.
2. **Bronze Layer (Delta Lake)**: AWS Glue PySpark jobs preserve source-level raw records with comprehensive metadata lineage (`ingest_timestamp`, `ingestion_run_id`, `source_system`, `source_file`, `schema_version`, and SHA-256 `record_hash`). Idempotency is enforced via Delta `MERGE`.
3. **Silver Layer (Delta Lake)**: Cleanses data, normalizes timestamps to UTC, standardizes mixed physical units to canonical standards (kW, kWh, °C, hPa, m/s), deduplicates via PySpark Window functions, isolates bad records to S3 `quarantine/`, and enriches generation with spatial weather and grid data.
4. **Data Quality Framework**: Dual validation via AWS Glue Data Quality (DQDL) and a custom validation engine executing completeness, validity, range, uniqueness, referential integrity, and freshness rules, pushing metrics to CloudWatch.
5. **Gold Layer (Delta Lake)**: Star schema featuring SCD Type 2 dimensions (`dim_site`), fact intervals (`fact_generation_interval`), modeled daily metrics (`fact_plant_daily`), suspected loss classification (`fact_energy_loss`), and equipment performance (`fact_equipment_performance`).
6. **Serving & Warehouse Layer**: Curated Gold data is synchronized into Amazon Redshift Serverless with distribution keys (`DISTSTYLE KEY`) and sort keys (`SORTKEY`) tailored for multi-plant analytics.
7. **Downstream Analytics & Serving**: Specialized analytical views in Amazon Redshift Serverless (`v_fleet_daily_summary`, `v_plant_performance_ranking`, `v_energy_loss_analysis`, `v_equipment_health`, `v_weather_generation_correlation`, and `v_eia_state_monthly_benchmark`) provide high-performance querying for fleet operations, loss forensics, and macro grid benchmarking. Power BI semantic models and reports are maintained downstream outside platform core scope.

---

## 2. Real Public Data Sources

| Source System | Category | Access Method / Endpoint | Primary Attributes |
| :--- | :--- | :--- | :--- |
| **NREL PVDAQ** | PV Plant Telemetry & Metadata | AWS OEDI Lake (`s3://oedi-data-lake/pvdaq/`) + API v3 | AC/DC power, POA irradiance, module temp, inverter efficiency |
| **NREL NSRDB** | Satellite Solar Irradiance | Official REST API (`api/nsrdb/v2/solar/psm3-2-2-download.json`) | GHI, DNI, DHI, solar zenith, clearsky radiation |
| **NASA POWER** | Meteorological & Weather | Official REST API (`api/temporal/hourly/point`) | 2m temperature, surface pressure, wind speed, precipitation |
| **US EIA v2** | Electricity Grid & Market | Official REST API (`api.eia.gov/v2/electricity/`) | State utility generation, solar fuel mix, retail tariffs |

---

## 3. Technology Stack & AWS Services

* **Storage**: Amazon S3 (single KMS-encrypted data lake bucket with partition-aware prefix layout), Delta Lake
* **Processing Engine**: AWS Glue 4.0 / PySpark (serverless distributed compute, Delta Lake MERGE, broadcast joins)
* **Ingestion**: AWS Lambda (Python 3.11 with connection pooling, retries, and backoff), boto3
* **Orchestration**: AWS Step Functions (ASL State Machine with parallel execution branches, exponential retries, and catch states)
* **Scheduling**: Amazon EventBridge Scheduler (configurable cron triggers)
* **Metadata & State**: AWS Glue Data Catalog, AWS Secrets Manager, Amazon DynamoDB (watermark control & audit table)
* **Governance & Security**: AWS Lake Formation, AWS IAM (least-privilege service roles), AWS KMS
* **Data Warehouse**: Amazon Redshift Serverless (8 RPU with auto-pause cost protection)
* **Observability**: Amazon CloudWatch (dashboards, metric filters, log groups) and Amazon SNS (alert notifications)
* **Infrastructure as Code**: Terraform >= 1.5.0 with modular structure

---

## 4. Repository Structure

```text
solar-fleet-data-platform/
├── architecture/
│   ├── architecture.png            # High-resolution architectural diagram
│   └── decisions.md                # Architecture Decision Records (ADR 001 - 005)
├── configs/
│   ├── dev.yaml                    # Development pipeline configuration
│   └── prod-example.yaml           # Production environment configuration
├── docs/
│   ├── business_problem.md         # Solar fleet business scenario & challenges
│   ├── data_sources.md             # Verified endpoints, schemas, and API contracts
│   ├── data_dictionary.md          # Complete data dictionary (Bronze, Silver, Gold)
│   ├── dq_strategy.md              # 30+ DQ rules, severity, and quarantine design
│   ├── incremental_loading.md      # Watermark management & overlap windows
│   ├── spark_optimization.md       # Optimization benchmark & stage analysis
│   ├── security.md                 # IAM least-privilege, KMS, and Lake Formation
│   ├── troubleshooting.md          # Failure modes and recovery procedures
│   └── runbook.md                  # Operational runbook for fleet operations
├── glue/
│   ├── bronze/                     # 01-04 Bronze PySpark jobs (PVDAQ, NSRDB, NASA, EIA)
│   ├── silver/                     # 05-07 Silver PySpark jobs (standardize, dedup, enrich)
│   ├── gold/                       # 08-12 Gold PySpark jobs (dims, facts, loss, Redshift)
│   ├── dq/                         # DQDL rules and PySpark validation engine
│   └── utils/                      # Production utilities (unit conversions, audit, SCD2, etc.)
├── infra/
│   └── terraform/                  # Modular IaC provisioning 13 AWS services
│       ├── main.tf                 # Root module wiring
│       ├── variables.tf            # Variables with strict validation
│       ├── outputs.tf              # Bucket ARNs, role ARNs, endpoints
│       └── modules/                # s3, iam, kms, glue, lambda, step_functions, etc.
├── ingestion/
│   ├── base_api_client.py          # Production client with jitter, 429 Retry-After, metrics
│   ├── nrel_nsrdb/                 # NSRDB API client & Lambda handler
│   ├── nasa_power/                 # NASA POWER API client & Lambda handler
│   ├── eia/                        # EIA API client with pagination & Lambda handler
│   └── pvdaq/                      # PVDAQ bulk/API client & Lambda handler
├── monitoring/
│   ├── cloudwatch/                 # Dashboard & alarm definitions
│   └── alerts/                     # SNS notification routing
├── orchestration/
│   ├── step_functions/             # ASL definitions for main pipeline & maintenance
│   └── eventbridge/                # Cron schedules (disabled by default)
├── powerbi/
│   ├── model.md                    # Star schema semantic model
│   ├── measures.md                 # Complete DAX measures (PR, CUF, Loss, Yield)
│   └── dashboard_design.md         # 6 executive and operational report page layouts
├── schemas/
│   ├── bronze/                     # YAML data contracts for Bronze sources
│   ├── silver/                     # YAML data contracts for Silver models
│   └── gold/                       # YAML data contracts for Gold star schema
├── scripts/
│   ├── cleanup.sh / cleanup.ps1    # Safe teardown scripts with confirmation
│   └── setup_dev.sh / setup_dev.ps1# Virtualenv & dependency bootstrap
├── sql/
│   ├── redshift/                   # DDL, dist/sort keys, COPY, and analytical views
│   └── validation/                 # Row count and data quality SQL checks
└── tests/
    ├── conftest.py                 # Pytest test fixtures
    ├── unit/                       # 62 unit tests (APIs, units, timestamps, rules, SCD2, DQ)
    └── integration/                # End-to-end integration test suites
```

---

## 5. Medallion Layer Specifications

### Bronze Layer (Raw to Delta)
* **Goal**: Retain source fidelity with zero loss of raw values.
* **Fields Injected**: `ingest_timestamp`, `ingestion_run_id`, `source_system`, `source_file`, `schema_version`, `record_hash`.
* **Idempotency**: Delta `MERGE` on `record_hash`. Re-running identical files results in 0 duplicate records.

### Silver Layer (Cleansed & Standardized)
* **Timestamp Normalization**: Multi-format parsing (ISO 8601, `MM/dd/yyyy`, unix epoch) converted to UTC. Original timestamp string and detected timezone metadata retained.
* **Unit Standardization**: Enforces canonical physical units across disparate sensors:
  * Power: converted to **kW** (from W, kW, MW)
  * Energy: converted to **kWh** (from Wh, kWh, MWh)
  * Temperature: converted to **°C** (from °F, K, °C)
  * Pressure: converted to **hPa** (from mbar, kPa, Pa)
  * Wind Speed: converted to **m/s** (from mph, km/h, m/s)
* **Deduplication**: PySpark `ROW_NUMBER() OVER (PARTITION BY business_key ORDER BY ingest_timestamp DESC)`. Duplicate records isolated to `s3://bucket/quarantine/duplicates/`.
* **Spatial Matching**: Haversine nearest-neighbor matching joins plant telemetry to nearest satellite grid points.

### Gold Layer (Star Schema Analytics)
* **Dimension Tables**:
  * `dim_date`: Full calendar hierarchy (day, week, month, quarter, year, fiscal).
  * `dim_site`: **SCD Type 2** tracking capacity upgrades, inverter retrofits, and tilt/azimuth modifications (`is_current`, `effective_from`, `effective_to`).
  * `dim_equipment`: Inverter, meter, and sensor dimension.
  * `dim_geography` & `dim_weather_location`: Spatial hierarchies.
* **Fact Tables**:
  * `fact_generation_interval`: Grain = `Site + Equipment + Timestamp Interval` (15-min).
  * `fact_plant_daily`: Daily aggregated generation, Performance Ratio, and Capacity Factor.
  * `fact_energy_loss`: Grain = `Site + Date`. Modeled expected energy vs. actual energy, categorized into suspected loss reasons:
    * `Suspected: LOW_IRRADIANCE`
    * `Suspected: EQUIPMENT_UNDERPERFORMANCE`
    * `Suspected: AVAILABILITY_GAP`
    * `Suspected: DATA_GAP`
    * `Suspected: UNKNOWN`
  * `fact_eia_state_monthly`: Grain = `State + Month + Sector + Fuel Type`. 1,629 verified records joined to `dim_source` for macro-grid utility comparison.
* **Serving Views**:
  * `v_eia_state_monthly_benchmark`: Decoupled aggregation CTEs comparing plant telemetry to regional EIA utility totals with data-coverage comparability gating.

---

## 6. Testing & Quality Verification

All business rules, unit converters, timestamp parsers, deduplication algorithms, SCD2 operations, schema evolutions, API retry mechanisms, and pipeline integration stages are covered by automated unit and integration tests:

```powershell
# Run the complete test suite (148 tests)
.\.venv\Scripts\pytest.exe -v
```

**Results**:
```text
tests/contract/test_oedi_pvdaq_contract.py ..          [  1%]
tests/integration/test_bronze_pipeline.py ....         [  4%]
tests/integration/test_gold_pipeline.py ...           [  6%]
tests/integration/test_redshift_load.py ......         [ 10%]
tests/integration/test_silver_pipeline.py ...          [ 12%]
tests/unit/test_api_clients.py ...............         [ 23%]
tests/unit/test_bronze_parsing.py .....               [ 26%]
tests/unit/test_business_rules.py .................... [ 39%]
tests/unit/test_dedup.py ....                         [ 41%]
tests/unit/test_dq_gate_and_dag.py .....              [ 44%]
tests/unit/test_eav_preservation.py .....              [ 47%]
tests/unit/test_glue_imports.py ...............       [ 57%]
tests/unit/test_idempotency.py ..                     [ 58%]
tests/unit/test_lambda_handlers.py ......              [ 62%]
tests/unit/test_lambda_packaging.py ....              [ 65%]
tests/unit/test_priority_remediation.py .............  [ 74%]
tests/unit/test_quality.py ......                     [ 78%]
tests/unit/test_scd2.py .........                     [ 84%]
tests/unit/test_schema_utils.py ......                [ 88%]
tests/unit/test_timestamp_utils.py .........          [ 94%]
tests/unit/test_unit_utils.py .............           [100%]
============================ 148 passed in 15.35s =============================
```

> **Cloud Verification**: Local test execution validates pure-Python transformations, SQL merge patterns, Step Functions ASL syntax, and API contracts. Live deployment has verified all 22 Medallion tables in AWS Glue Data Catalog, and tables and analytical views on Amazon Redshift Serverless (`solar_analytics`).

---

## 7. Docker Development & Containerized Testing

The platform provides a unified container environment mirroring the official **AWS Glue 4.0 runtime** (`public.ecr.aws/glue/aws-glue-libs:glue_libs_4.0.0_image_01`) with Apache Spark 3.3.0 and Delta Lake 2.2.0:

```bash
# 1. Run automated test suite inside Glue 4.0 container
docker compose run --rm test-runner

# 2. Launch interactive PySpark development shell
docker compose run --rm dev-shell

# 3. Launch interactive JupyterLab on port 8888 for Delta Lake exploration
docker compose up jupyter
```

---

## 8. CI/CD & DevSecOps Architecture

Continuous Integration and Continuous Deployment are automated via **GitHub Actions** and secured with least privilege:

1. **Continuous Integration (`.github/workflows/ci.yml`)**:
   - **Secret Leak Prevention**: Scans repository with `gitleaks` on every push and pull request.
   - **IaC Security Gate**: Validates Terraform infrastructure modules using `trivy` for high/critical security misconfigurations.
   - **Package Integrity Verification**: Builds and enforces deployment bundle constraints (zero C-extension `.dll`/`.pyd`/`.so` binaries, size thresholds, handler presence).
   - **Regression Testing**: Runs all 219+ unit, contract, and integration tests across Python 3.11 and PySpark modules.
   - **Terraform Formatting & Validation**: Enforces standard style (`terraform fmt -check`) and syntactical correctness (`terraform validate`).
2. **Continuous Deployment (`.github/workflows/cd.yml`)**:
   - Authenticates to AWS using **GitHub OpenID Connect (OIDC)** via short-lived STS tokens, eliminating static AWS Access Keys in GitHub Secrets.
   - Deploys updated PySpark jobs and utility archives to the S3 Data Lake with KMS Customer Managed Key encryption (`alias/solar-fleet-key-prod`).
   - Updates AWS Lambda function code and triggers automated non-mutating preflight reachability checks (`solar-fleet-config-validator-prod`).
3. **Pre-Commit Enforcement (`.pre-commit-config.yaml`)**:
   - Runs `gitleaks`, `black`, `flake8`, `check-yaml`, `check-json`, and `terraform_fmt` locally before git commits.

---

## 9. Production Evidence Storytelling & 1 TB Scale Benchmark

*(All AWS Console screenshots below have been audited and sanitized in [`Linkdin/`](Linkdin/) with AWS Account IDs and console usernames redacted; full walkthrough available in [`Linkdin/SOLAR_FLEET_PORTFOLIO_SHOWCASE.md`](Linkdin/SOLAR_FLEET_PORTFOLIO_SHOWCASE.md).)*

### 9.1 Stage 3: 1 TB (8.2 Billion Rows) Physical Scale Benchmark
To validate distributed PySpark & Delta Lake performance at enterprise scale, `solar-fleet-benchmark-stage3-1tb-dev` processed **1,026.072 GB (2,850 raw CSV files / 8,200,000,000 rows)** across Bronze, Silver, and Gold Delta tables (`docs/scale_validation/1TB/1TB_SCALE_BENCHMARK_AND_FINDINGS.md`):
- **Compute & Speed:** **50 × G.2X Glue 4.0 workers (100 DPUs / 784 Cores)** finished in **53 minutes 15 seconds** (88.75 DPU-Hours = **$39.05 total compute cost**).
- **Zero-Failure Reliability:** **32,503 / 32,503 Spark tasks** succeeded with **0 failed tasks (0.0% failure rate)**, processing **1.1 TiB input**, **502.4 GiB shuffle read**, and **492.3 GiB shuffle write**.
- **Silver Compaction:** Compacted to **371 Delta files** averaging **237.27 MiB**.

| Glue 4.0 1 TB Run Summary | Spark UI (784 Cores • 32,503 Tasks • 0 Failures) |
|---|---|
| ![Glue 1TB Summary](Linkdin/SS-07_glue_job_run_1tb_50_workers_summary.png) | ![Spark UI 1TB Executors](Linkdin/SS-08_spark_ui_1tb_32503_tasks_zero_failures.png) |

---

### 9.2 Production Infrastructure, Ingestion Control & Catalog Verification
- **IAM & S3 Perimeter:** Least-privilege service roles (`solar-fleet-prod-glue-execution-role`) + SSE-KMS CMK encryption + Versioning + all 4 Public Access Blocks enabled across `raw/`, `bronze/`, `silver/`, `gold/`, `quarantine/` (verified **0 corrupt objects**), `lineage/`, and `audit/`.
- **DynamoDB Watermarks & EventBridge:** `solar-fleet-ingestion-control-prod` tracks high-watermarks (`2026-11-16` PVDAQ/NASA, `2026-10` EIA) with 0 stale leases; EventBridge automates daily & weekly runs.
- **Glue 4.0 Jobs & Catalog:** All **14 production Glue jobs** and **27 registered Data Catalog tables** deployed cleanly.

| IAM Trust Policy (Redacted) | S3 Medallion Prefix Layout | DynamoDB Watermarks (Redacted) |
|---|---|---|
| ![IAM Role](Linkdin/MAN-P1-08_iam_execution_roles.png) | ![S3 Medallion](Linkdin/SS-09_s3_medallion_buckets_overview.png) | ![DynamoDB Control](Linkdin/MAN-P1-02_dynamodb_control_table.png) |

| 14 Glue 4.0 Jobs Inventory | Glue Data Catalog (Redacted) | EventBridge Schedule (Redacted) |
|---|---|---|
| ![Glue Jobs](Linkdin/MAN-P1-03_glue_jobs_list.png) | ![Glue Catalog](Linkdin/MAN-P1-04_glue_data_catalog.png) | ![EventBridge](Linkdin/MAN-P1-07_eventbridge_schedules.png) |

---

### 9.3 Cloud Data Warehousing, SQL Parity & Observability
- **Amazon Redshift Serverless (`solar_analytics`):** 8 RPU workgroup hosting **15 Star Schema tables** & **8 analytical views** with least-privilege RBAC (`solar_prod_app`).
- **Live SQL Verification:** Direct `UNION ALL` query confirmed **3,419,153 rows** in `fact_generation_interval` (**3,502,732 total rows** across all 15 analytical tables); Athena validated all 15 Gold tables + `lineage_bridge` in **269 ms** (`pub_fact_plant_daily` = 1,798 site-days).
- **CI/CD & Observability:** AWS CodeBuild Build #5 passed inside pinned Glue 4.0 Docker image (**0 application CVEs**); 8 CloudWatch Alarms guard Step Functions & Lambdas under a **$50.00/mo AWS Budgets cap**.

| Redshift Star Schema & Grants | Redshift Live Row Counts (Redacted) | Athena Validation |
|---|---|---|
| ![Redshift Star Schema](Linkdin/06_redshift_serverless_star_schema.png) | ![Redshift Row Counts](Linkdin/MAN-P3-02_redshift_row_counts.png) | ![Athena Query](Linkdin/MAN-P3-03_athena_query_results.png) |

| CodeBuild Build #5 Succeeded (Redacted) | CloudWatch Health Alarms | Glue Recovery Dashboard |
|---|---|---|
| ![CodeBuild Success](Linkdin/MAN-P2-02_codebuild_build5_success.png) | ![CloudWatch Alarms](Linkdin/MAN-P1-09_cloudwatch_alarms.png) | ![Glue Recovery](Linkdin/SS-11_glue_monitoring_dashboard_recovery02.png) |

---

### 9.4 Real Production Challenges & Forensic Fixes (Verified)

| Incident | Failure Symptom | Root Cause | Verified Fix & Impact |
|---|---|---|---|
| **INC-01** | SFN `GoldEnergyLoss` rejected `--target_date_key` | Unquoted integer `$.date_key` rejected by Glue CLI | Converted to string using `States.Format` in Step Functions ASL |
| **INC-03** | Job 07 `SortMergeJoin` triggered **14.8 GB shuffle** (24m 42s) | Dimension tables lacked broadcast hints | Wrapped dims in `F.broadcast()` in `07_silver_enrich.py` $\rightarrow$ **4m 18s (5.7x faster) & 0.0 GB shuffle** |
| **INC-05/07** | Job 10 `replaceWhere` threw `ClassCastException` | Spark 3.3 Catalyst bug on dynamic Delta `replaceWhere` | Replaced with atomic partition-scoped `DeltaTable.merge()` (`MAN-P2-01` — succeeded in 124s) |
| **INC-08** | Maui Site 2105 reported 400% availability / null PR | Mixed meter/inverter sensors & missing pyranometer | Segregated sensor types in Silver & clamped PR to $[0.0, 1.20]$ |
| **INC-09** | Redshift permission denied & Spectrum ordinal mismatch | Missing schema grants & column order drift | Applied granular `sql/grants.sql` & deterministic column ordering |
| **INC-10** | CodeBuild Build #4 failed on Trivy exit code 2 | 14 unfixable upstream AWS AL2 OS CVEs | Split app-layer gate (**0 HIGH/CRITICAL app CVEs**) in Build #5 |
| **INC-11** | Crashed jobs triggered `ConcurrencyLockException` | Missing stale-lease TTL in DynamoDB control table | Implemented `is_run_stale(timeout_hours=2)` (`MAX_LEASE_SECONDS=7200`) |
| **FinOps** | Dev scale tests retained 2.69 TB non-current versions | 105,871 orphaned S3 versions/delete markers | `scripts/purge_scale_test_versions.py` freed **2.69 TB (~$62/mo saved)** |

![Job 10 Delta MERGE Fix](Linkdin/MAN-P2-01_glue10_job_run_success.png)

---

## 10. Data Contracts & Schema Governance (`docs/data-contracts/`)

All upstream ingestion streams and downstream Gold business KPIs are governed by versioned **Data Contracts (v1.2.0)** stored in [`docs/data-contracts/`](docs/data-contracts/):

| Contract ID | Dataset / Scope | Grain & Natural Business Key | Target Tables & Views | SLA / Key Invariant | Document |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`CTR-SRC-PVDAQ-001`** | **NREL PVDAQ** (`pv_performance`) | 5–15 min per equipment (`site_id + system_id + equipment_id + event_timestamp_utc`) | `silver/pv_measurements`, `fact_generation_interval`, `fact_plant_daily` | 0% key nulls; duplicates $\rightarrow$ `quarantine/duplicates/`; Site 2105 missing DC/POA must stay `NULL` | [`pvdaq_contract_v1.md`](docs/data-contracts/pvdaq_contract_v1.md) |
| **`CTR-SRC-NSRDB-001`** | **NREL NSRDB** (`solar_weather`) | Hourly per location (`weather_location_key + date_key + event_timestamp_utc + source_system`) | `silver/weather`, `fact_weather_hourly` | Mandatory `leap_day=true` & `utc=true`; 5-year completeness invariant = **175,296 rows** ($4 \times 43,824$) | [`nsrdb_contract_v1.md`](docs/data-contracts/nsrdb_contract_v1.md) |
| **`CTR-SRC-NASA-001`** | **NASA POWER** (`meteorology`) | Hourly per coordinate (`weather_location_key + date_key + event_timestamp_utc + source_system`) | `silver/weather`, `fact_weather_hourly` (176,064 rows) | 7-day lookback; 120h SLA; preserves **768** physical duplicate location-hours without mutation | [`nasa_power_contract_v1.md`](docs/data-contracts/nasa_power_contract_v1.md) |
| **`CTR-SRC-EIA-001`** | **US EIA v2** (`electricity_data`) | Monthly per US State (`state + year_month_key + sector_id + fuel_type`) | `silver/eia_generation`, `fact_eia_state_monthly`, `fact_utility_rates_monthly` | 90-day lookback (`offset`/`length=5000`); 60-day reporting lag; 2,160h SLA | [`eia_contract_v1.md`](docs/data-contracts/eia_contract_v1.md) |
| **`CTR-BUS-GOLD-001`** | **Gold Business Metrics & Loss** | Daily site & interval KPIs (`solar_analytics` serving schema) | `fact_plant_daily`, `fact_energy_loss`, `v_fleet_daily_summary`, `v_energy_loss_analysis` | Canonical $E_{\text{actual}}$, Specific Yield ($0.0\text{–}8.5$ kWh/kWp), $CF$, $PR$ ($\eta_{\text{derate}}=0.85$), & 5-category loss rules | [`gold_business_metrics_contract_v1.md`](docs/data-contracts/gold_business_metrics_contract_v1.md) |

### Key Contract Mandates Enforced in Code
1. **Maui (Site 2105) Physical Sensor Non-Imputation (`CTR-SRC-PVDAQ-001`, `CTR-BUS-GOLD-001`):** Site 2105 lacks physical POA irradiance and DC array sensors; therefore `poa_irradiance`, `dc_power_kw`, `inverter_efficiency`, and equipment `performance_ratio` **must remain `NULL`** (never imputed from satellite GHI).
2. **NSRDB Leap-Year & UTC Completeness (`CTR-SRC-NSRDB-001`):** Ingestion enforces `utc=true` and `leap_day=true` to guarantee Feb 29, 2020 coverage (`175,296` total 5-year rows across 4 sites).
3. **NASA POWER Source Revision Preservation (`CTR-SRC-NASA-001`):** Preserves all `768` upstream parameter-revision rows in `fact_weather_hourly` (`176,064` rows) while operational views (`v_fact_weather_hourly_classified`) handle deduplicated presentation.
4. **Gold Energy Loss Classification (`CTR-BUS-GOLD-001`):** Daily expected energy ($E_{\text{expected}} = H_{\text{poa}} \times P_{\text{dc\_nameplate\_kw}} \times 0.85$) and losses ($E_{\text{loss}} = \max(0, E_{\text{expected}} - E_{\text{actual}})$) are categorized into `Low Irradiance`, `Equipment Underperformance`, `Availability Gap`, `Data Gap`, and `Normal / Unknown`.

---

## 11. Enterprise Architecture, Lineage, Remediation & Scale Documentation (`docs/`)

In addition to the Data Contracts above, the full engineering documentation suite (with all sensitive Account IDs, emails, and local paths redacted) is included under [`docs/`](docs/):

| Document / Folder | Files | Purpose & Highlights |
| :--- | :---: | :--- |
| **[`ENTERPRISE_PROJECT_HANDOVER_AND_ARCHITECTURE_REFERENCE.md`](docs/ENTERPRISE_PROJECT_HANDOVER_AND_ARCHITECTURE_REFERENCE.md)** | 1 | Master Platform v1.2.0 Handover Manual — IEC 61724 solar analytics (PR, CUF, Specific Yield), Sequential Multi-Source DQ Firewall, Bi-Directional Reverse Lineage Bridge, and Multi-Tier Serving |
| **[`business_problem.md`](docs/business_problem.md)** | 1 | Solar fleet business scenario, data silos, schema drift challenges, macro grid benchmarking goals, and target SLAs |
| **[`docs/data-lineage/DATA_LINEAGE_AND_PROVENANCE_DESIGN.md`](docs/data-lineage/DATA_LINEAGE_AND_PROVENANCE_DESIGN.md)** | 1 | End-to-end column & record provenance (`_record_hash`, `_ingestion_run_id`, Gold-to-Raw reverse lineage bridge) |
| **[`docs/infrastructure/`](docs/infrastructure/)** | 11 | Terraform IaC architecture, IAM least-privilege boundaries, KMS CMK encryption, and Lake Formation governance |
| **[`docs/production_readiness/`](docs/production_readiness/)** | 27 | Go-live acceptance criteria, runtime validation reports, and Stage 1/2/3 readiness evidence |
| **[`docs/remediation/`](docs/remediation/)** | 15 | Forensic remediation reports covering NASA POWER, PVDAQ contracts, EIA v2, equipment efficiency, weather correlation, and Lake Formation hardening |
| **[`docs/scale_validation/`](docs/scale_validation/)** | 10 | 10 GB, 100 GB, 1.026 TB (8.2B rows) benchmark findings and 5-Year Real Data execution reports |

---

## 12. Cost Controls & Operational Safety

1. **Serverless Footprint**: All ingestion (Lambda) and processing (Glue) jobs run on-demand with 0 always-on cluster idle cost.
2. **Redshift Serverless Auto-Pause**: Automatically shuts down compute workgroups after 5 minutes of inactivity (`300 seconds`).
3. **Partition Pruning**: Minimizes S3 query costs and avoids full-bucket scans.
4. **Automated Teardown**: Provided `scripts/cleanup.sh` and `scripts/cleanup.ps1` safely destroy all cloud assets with interactive confirmations.

---

## 13. License

Licensed under the Apache License, Version 2.0. See LICENSE for details.

