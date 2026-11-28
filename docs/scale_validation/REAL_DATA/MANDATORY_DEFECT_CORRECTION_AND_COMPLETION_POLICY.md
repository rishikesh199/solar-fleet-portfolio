# MANDATORY DEFECT CORRECTION AND COMPLETION POLICY
**Project:** Enterprise Solar Fleet Data Platform  
**Environment:** AWS DEV (`<AWS_ACCOUNT_ID>`) | **Region:** `us-east-1`  
**S3 Bucket:** `solar-fleet-data-dev-dce2bda6`  
**Branch:** `remediation/master-remediation`  
**Classification:** MANDATORY OPERATIONAL POLICY & COMPLETION PROTOCOL  

---

## 1. Policy Overview: Testing Without Correction Is Not Completion

This document establishes the binding operational protocol governing the five-year genuine source ingestion and end-to-end Medallion processing. 

Merely running a test and printing an error report is explicitly defined as **incomplete**. The objective is the delivery of a **fully corrected, operating data engineering platform** serving genuine observations across all layers into Amazon Redshift Serverless.

---

## 2. The 7-Step Defect Correction Protocol

For every material defect or failure encountered across ingestion, transformation, data quality (DQ), or Redshift publishing:

```
┌────────────────────────────────────────────────────────────────────────┐
│ STEP 1: DEFECT IDENTIFICATION & IMPACT QUANTIFICATION                   │
│ Capture exact failing component, stack trace, and count of affected    │
│ records. Isolate whether failure is schema, data type, or network.     │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ STEP 2: ROOT-CAUSE INVESTIGATION                                       │
│ Trace failure to existing source code, configuration YAML, mapping,    │
│ or cloud resource permissions. Never guess or apply superficial hacks. │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ STEP 3: SURGICAL MINIMAL CORRECT FIX                                   │
│ Implement the smallest correct, production-grade change directly in    │
│ the existing component. Preserve all surrounding logic and comments.  │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ STEP 4: STRICT PROHIBITIONS ENFORCEMENT                                │
│ - NEVER suppress errors or catch-all silently                          │
│ - NEVER disable or weaken DQ rules                                     │
│ - NEVER fabricate synthetic records or substitute missing values       │
│ - NEVER bypass database constraints or foreign keys                    │
│ - NEVER mark an incomplete or failed execution as PASS                 │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ STEP 5: ISOLATED IDEMPOTENT RE-EXECUTION                               │
│ Re-run ONLY the specific affected stage using idempotent Delta MERGE   │
│ or overwrite semantics. Do NOT rerun completed upstream stages.        │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ STEP 6: DEFECT REMEDIATION VERIFICATION                                │
│ Verify that the defect is completely resolved and row counts match     │
│ expectations before allowing downstream dependent stages to run.       │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ STEP 7: PRESERVATION OF SUCCESSFUL OUTPUTS                             │
│ Completed stages (e.g. Bronze or Silver) remain preserved and cached   │
│ to protect AWS compute budget and avoid redundant processing.          │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Strict Completion Criteria

The real-data milestone is complete **only** when all eight of the following conditions are simultaneously met:

1. **All Eligible Genuine Sources Ingested**:
   - PVDAQ Maui Site 2105 (Complete 4.92-year history: 2018-12-15 to 2023-11-15).
   - NREL NSRDB (Hourly solar radiation for Maui, Golden, Denver, Phoenix: 2019–2023).
   - NASA POWER (Hourly atmospheric weather for the 4 locations: 2019–2023).
   - US EIA API v2 (Monthly state solar net generation and utility retail sales/prices: 2019–2023).
   *(Any source blocked by external provider constraints must have an exact documented technical blocker).*
2. **Material Defects Corrected and Verified**:
   - Every discovered defect in schema parsing, column sanitization, timestamp conversion, or Redshift DDL has been surgically resolved and re-verified.
3. **Medallion Pipeline Completed**:
   - Bronze Delta tables created with complete source provenance (`is_synthetic = false`).
   - Silver standardization, deduplication, and spatial enrichment executed cleanly.
   - Gold dimensional star schema (7 dimensions, 5 fact tables) materialized.
4. **Separate Redshift Database Loaded**:
   - A dedicated Redshift database (`solar_dw`) or dedicated real-data schema (`solar_analytics`) contains the intended genuine dataset.
5. **All Six Analytical Serving Views Executing Successfully**:
   - `v_fleet_daily_summary`
   - `v_plant_performance_ranking`
   - `v_energy_loss_analysis`
   - `v_equipment_health`
   - `v_weather_generation_correlation`
   - `v_eia_state_monthly_benchmark`
6. **Data Quality and Provenance Passed**:
   - 30+ DQ rules pass or appropriately route non-compliant records to quarantine.
   - Zero synthetic rows in canonical business tables (`COUNT(*) WHERE is_synthetic = true == 0`).
7. **Baseline and Benchmark Isolation Preserved**:
   - Existing databases and benchmark datasets (`scale-tests/`) remain 100% untouched.
8. **Budget Ceilings Respected**:
   - Total cumulative AWS spend remains strictly within the approved USD $98.00 ceiling.

---

## 4. End-to-End Execution Sequence

The genuine five-year ingestion workflow is executed through distinct gates:

```
STAGE 1: RAW INGESTION & LANDING
├── 1.1 PVDAQ Maui 2105 S3 Copy (s3://oedi-data-lake/.../2105_OEDI/data/ ──▶ raw/pvdaq/)
├── 1.2 NSRDB 5-Year Extraction (4 locations, 2019-2023 ──▶ raw/nsrdb/)
├── 1.3 NASA POWER 5-Year Extraction (4 locations, 2019-2023 ──▶ raw/nasa_power/)
└── 1.4 US EIA 5-Year Extraction (Form 923 & Form 861M ──▶ raw/eia/)
[GATE 1 VERIFICATION: Raw object manifest, non-empty payloads, zero benchmark paths]

STAGE 2: BRONZE DELTA INGESTION
├── 2.1 solar-fleet-01_bronze_pvdaq-dev (Wide-to-Bronze Delta with provenance)
├── 2.2 solar-fleet-02_bronze_nsrdb-dev (Hourly solar radiation Delta)
├── 2.3 solar-fleet-03_bronze_nasa_power-dev (Hourly meteorology Delta)
└── 2.4 solar-fleet-04_bronze_eia-dev (Monthly generation & rates Delta)
[GATE 2 VERIFICATION: Table existence, schema compliance, is_synthetic = false]

STAGE 3: SILVER MEDALLION TRANSFORMATION
├── 3.1 solar-fleet-05_silver_standardize-dev (UTC normalization, unit conversions)
├── 3.2 solar-fleet-06_silver_deduplicate-dev (Window deduplication, duplicate quarantine)
└── 3.3 solar-fleet-07_silver_enrich-dev (Spatial grid mapping, daytime flags)
[GATE 3 VERIFICATION: DataQualityEngine execution, zero synthetic contamination]

STAGE 4: GOLD STAR SCHEMA MATERIALIZATION
├── 4.1 solar-fleet-08_gold_dimensions-dev (dim_site SCD2, dim_date, dim_equipment, dim_weather_location)
├── 4.2 solar-fleet-09_gold_generation-dev (fact_generation_interval, fact_weather_hourly)
├── 4.3 solar-fleet-10_gold_energy_loss-dev (fact_energy_loss, root-cause loss classification)
└── 4.4 solar-fleet-11_gold_daily_metrics-dev (fact_plant_daily, fact_equipment_performance)
[GATE 4 VERIFICATION: Referentials integrity, metric reasonableness, core window flags]

STAGE 5: REDSHIFT SERVERLESS PUBLISHING & VIEW VALIDATION
├── 5.1 Initialize dedicated Redshift database / schema (solar_analytics)
├── 5.2 Execute solar-fleet-12_publish_redshift-dev (COPY into Redshift Serverless)
├── 5.3 Deploy and execute all 6 analytical SQL views
└── 5.4 Execute final provenance & zero-synthetic integrity query
[GATE 5 VERIFICATION: All 6 views return valid rows, synthetic count == 0, spend reconciled]
```

---

## 5. Ratification & Binding Commitment

This policy is active and binding for all code changes, test runs, and defect remediations. Testing is conducted iteratively, but completion is claimed **only** when all six analytical views query live genuine data without errors and all completion criteria are verified.
