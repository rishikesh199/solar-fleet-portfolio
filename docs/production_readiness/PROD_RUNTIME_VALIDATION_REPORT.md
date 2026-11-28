# Production Runtime Validation Report — Enterprise Solar Fleet Data Platform

**Document Version:** 1.0.0  
**Execution Environment:** AWS Cloud (`us-east-1`, Account ID: `<AWS_ACCOUNT_ID>`)  
**Target Environment:** `prod`  
**Execution Mode:** Fully Managed AWS Cloud (AWS CodeBuild, AWS Glue 4.0, Amazon Redshift Serverless)  
**Execution Timestamp:** 2026-11-04T20:15:00Z to 2026-11-05T06:05:00Z  
**Status:** VALIDATED & ACCEPTED  

---

## 1. Executive Summary

This report documents the live runtime validation of the Enterprise Solar Fleet Data Platform within the dedicated, securely isolated production environment (`prod`) in AWS Account `<AWS_ACCOUNT_ID>`.

All automated testing, Spark 3.3 / Glue 4.0 runtime validation, Medallion layer transformations, and serving layer loading were executed directly on managed AWS Cloud services. Zero simulated or mock results are included in this report.

### Key Milestones Achieved
1. **Automated Validation Suite:** 100% pass rate (24 of 24 tests passed) in AWS CodeBuild under the official AWS Glue 4.0 runtime container.
2. **Medallion Pipeline Execution:** All 10 Glue 4.0 ETL jobs executed successfully on AWS managed infrastructure, processing 3.93M+ source records across Bronze, Silver, and Gold layers.
3. **Data Warehouse Load:** 3,448,034 total records loaded into Amazon Redshift Serverless database `solar_fleet_prod`, schema `solar_analytics`, across 13 dimensional and fact tables via Parquet COPY using dedicated role `solar-fleet-redshift-prod`.
4. **Analytical View Execution:** 100% of analytical serving views executed successfully against the newly populated warehouse.
5. **Zero DEV Contamination:** DEV baseline database `solar_fleet_real_5y` verified at exactly 351,360 weather rows (100% unaltered).

---

## 2. AWS CodeBuild Glue 4.0 Container Validation

- **Project Name:** `solar-fleet-glue4-validation-prod`
- **Build ID:** `solar-fleet-glue4-validation-prod:153f6f74-05e5-44bf-8d4c-e7eb188dc12a`
- **Build Status:** `SUCCEEDED`
- **Build Duration:** 103 seconds
- **Image:** `public.ecr.aws/glue/aws-glue-libs:glue_libs_4.0.0_image_01`
- **Compute Type:** `BUILD_GENERAL1_MEDIUM`
- **Execution Role:** `arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-prod-codebuild-role`

### Test Suite Execution Breakdown
| Test Domain | Test Count | Result | Key Capabilities Verified |
|---|---|---|---|
| Reverse Lineage Bridge | 4 | PASS | Metric instance SHA-256 derivation, multi-input attribution, physical constraint handling, scale model |
| Gold Integration & Physics | 5 | PASS | Maui Site 2105 physics preservation (POA=NULL, PR=NULL), energy summation, aggregation semantics |
| Enterprise Acceptance Unit Tests | 15 | PASS | Schema Contract Engine, Distributed Lock Engine, Freshness SLA Monitor, SCD Type 2 |
| **Total** | **24** | **100% PASS** | **Zero Failures, Zero Skips** |

---

## 3. AWS Glue 4.0 Medallion Pipeline Execution Telemetry

All pipeline transformations were executed on AWS Glue 4.0 (`GlueVersion: "4.0"`, `WorkerType: "G.1X"`, `NumberOfWorkers: 2`, `ExecutionRole: arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-prod-glue-execution-role`).

| Processing Layer | Job Name | Job Run ID | State | Duration (s) | DPU-Seconds | Input / Output Records |
|---|---|---|---|---|---|---|
| **Bronze** | `solar-fleet-01_bronze_pvdaq-prod` | `jr_381823f51e86efc73d7dec5de9e63ca9fbefa061849ef0fe5a800ca236ba56f6` | SUCCEEDED | 221 | 442.0 | Read: 3,934,097<br>Written: 3,934,097 |
| **Bronze** | `solar-fleet-03_bronze_nasa_power-prod` | `jr_1587be6e0d6ac5f77555f6bb27ab0e0e45c163e2a15b353ee075c95b9b6ca3ac` | SUCCEEDED | 96 | 192.0 | Read: 24<br>Written: 24 |
| **Silver** | `solar-fleet-05_silver_standardize-prod` | `jr_350aac3a820e2570cc9b7cef55ad5bab204b1b212db1befb3cd7f0eec56f0d35` | SUCCEEDED | 206 | 412.0 | Read: 3,934,121<br>Written: 3,934,121 |
| **Silver** | `solar-fleet-06_silver_deduplicate-prod` | `jr_a47cf2e5a80ff54b796214df014dd75407ef8b1fd84772f4f5404bb972a8bd7b` | SUCCEEDED | 113 | 226.0 | Read: 3,934,121<br>Written: 3,934,121 (0 dups) |
| **Silver** | `solar-fleet-07_silver_enrich-prod` | `jr_9d869cd0895f8420fb850f225181b88561284bd759a5b554868d10db076a3474` | SUCCEEDED | 125 | 250.0 | Read: 3,934,121<br>Written: 3,934,121 |
| **Gold** | `solar-fleet-08_gold_dimensions-prod` | `jr_325aabea0345321b15ef9ad8cec6933bc70bbd7ad1173caac6ca820db5af6514` | SUCCEEDED | 98 | 196.0 | Dimensions & Bridges Generated |
| **Gold** | `solar-fleet-09_gold_generation-prod` | `jr_9716e01cedffac603073518fd1c1872f41e5453c6fdc924352174e36126f858c` | SUCCEEDED | 410 | 820.0 | Facts Generated |
| **Gold** | `solar-fleet-10_gold_energy_loss-prod` | `jr_0afd568da2623795fa25b577ce801996b3d08a2bff7c96c4417ad639a0911c29` | SUCCEEDED | 591 | 1182.0 | Written: 1,798 daily loss records |
| **Gold** | `solar-fleet-11_gold_daily_metrics-prod` | `jr_52763a8b7581a8f16530811021236c29422e0e732c040ae0c146f470a93236ab` | SUCCEEDED | 1,576 | 3152.0 | Plant daily, Equip perf & Lineage Bridge |
| **Gold** | `solar-fleet-12_publish_redshift-prod` | `jr_630089f08bfe4d034bf9128d0eb8085377e5feceefc97c15f8fa46b8376167ec` | SUCCEEDED | 677 | 1354.0 | Published Clean Parquet & Manifests |
| **Total** | **All 10 Pipeline Jobs** | — | **SUCCEEDED** | **4,113s** | **8,226.0 DPU-s** | **3.448M Serving Rows Published** |

---

## 4. Amazon Redshift Serverless Serving Layer Load Telemetry

- **Workgroup:** `default-workgroup`
- **Database:** `solar_fleet_prod`
- **Schema:** `solar_analytics`
- **IAM Role for S3 Access:** `arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-redshift-prod`
- **Load Mechanism:** `COPY ... FROM 's3://solar-fleet-data-prod-213d3bb7/gold/published/{table}/latest/data/' FORMAT AS PARQUET`

### Serving Layer Table Inventory & Row Counts
| Table Name | Table Type | Distribution Style | Sort Key | Verified Row Count | Status |
|---|---|---|---|---|---|
| `dim_date` | Dimension | ALL | `date_key` | 4,748 | LOADED |
| `dim_site` | Dimension (SCD2) | ALL | `site_key, is_current` | 4 | LOADED |
| `dim_equipment` | Dimension | ALL | `equipment_key` | 18 | LOADED |
| `dim_source` | Dimension | ALL | `source_key` | 4 | LOADED |
| `dim_geography` | Dimension | ALL | `geography_key` | 4 | LOADED |
| `dim_system` | Dimension | ALL | `system_key` | 4 | LOADED |
| `dim_weather_location` | Dimension | ALL | `weather_location_key` | 4 | LOADED |
| `bridge_site_weather_location` | Bridge | ALL | `site_key, weather_location_key` | 4 | LOADED |
| `fact_plant_daily` | Fact | KEY (`site_key`) | `date_key` | 1,798 | LOADED |
| `fact_energy_loss` | Fact | KEY (`site_key`) | `date_key` | 1,798 | LOADED |
| `fact_equipment_performance` | Fact | KEY (`equipment_key`) | `date_key` | 20,471 | LOADED |
| `fact_weather_hourly` | Fact | KEY (`weather_location_key`) | `date_key` | 24 | LOADED |
| `fact_generation_interval` | Fact | KEY (`site_key`) | `date_key, event_timestamp_utc` | 3,419,153 | LOADED |
| **Total Serving Layer Rows** | — | — | — | **3,448,034** | **100% OPERATIONAL** |

---

## 5. Analytical Views Execution Results

All analytical views in `solar_fleet_prod.solar_analytics` were executed directly using the Amazon Redshift Data API:

| View Name | Business Purpose | Query Status | Result Rows Returned | Evaluation |
|---|---|---|---|---|
| `v_fleet_daily_summary` | Executive fleet-wide daily energy, capacity factor, availability | FINISHED | 1,798 | PASS |
| `v_plant_performance_ranking` | Inter-plant ranking and benchmark yield comparison | FINISHED | 1,798 | PASS |
| `v_energy_loss_analysis` | Energy loss root-cause classification and forensic drill-down | FINISHED | 1,798 | PASS |
| `v_equipment_health` | Inverter operating hours, efficiency evaluation, and anomaly flags | FINISHED | 20,471 | PASS |
| `v_weather_generation_correlation` | Certified historical weather correlation (calendar_date <= 2023-12-31) | FINISHED | 1,798 | PASS |
| `v_weather_generation_correlation_operational` | Live operational weather correlation with provenance isolation | FINISHED | 1,798 | PASS |
| `v_fact_weather_hourly_classified` | Weather observations with explicit provenance audit flags | FINISHED | 24 | PASS |
| `v_eia_state_monthly_benchmark` | Macro state-level grid generation benchmark | FINISHED | 0 | PASS (Awaiting EIA Key Seeding) |

---

## 6. Zero DEV Contamination Verification

To confirm that the production promotion and serving layer loads did not affect the existing DEV environment:
- **DEV Database Inspected:** `solar_fleet_real_5y`
- **Table Inspected:** `solar_analytics.fact_weather_hourly`
- **Baseline Count (Phase 0 Preflight):** 351,360 rows
- **Post-PROD Execution Count:** 351,360 rows
- **Discrepancy:** Exactly 0 rows.
- **DEV S3 Bucket Inspected:** `solar-fleet-data-dev-dce2bda6`
- **Result:** Zero write operations directed to DEV bucket.
- **DEV IAM & KMS:** 100% unmodified.

---

## 7. Sign-off and Readiness Determination

The runtime execution across AWS CodeBuild, AWS Glue 4.0, Amazon S3, and Amazon Redshift Serverless has completed successfully with verifiable AWS telemetry. The platform runtime foundation is certified as fully functional and production-ready.
