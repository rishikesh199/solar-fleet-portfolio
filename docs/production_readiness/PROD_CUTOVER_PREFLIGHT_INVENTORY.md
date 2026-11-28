# Enterprise Solar Fleet Data Platform — Production Cutover Preflight Inventory

**Document ID:** SFDP-PROD-PREFLIGHT-001  
**Timestamp (UTC):** 2026-11-04T14:37:45.613283+00:00  
**AWS Account ID:** `<AWS_ACCOUNT_ID>` (Region: `us-east-1`)  
**Caller Identity:** `arn:aws:iam::<AWS_ACCOUNT_ID>:user/solar-fleet-dev-admin`  

---

## 1. Canonical DEV Baseline Invariants (Protected)

The following baseline metrics were captured from the accepted DEV environment prior to starting any PROD cutover operations. These resources must remain strictly unaltered:

- **DEV S3 Bucket:** `solar-fleet-data-dev-dce2bda6` (Object count: 1000)
- **DEV KMS Key:** `alias/solar-fleet-key-dev`
- **DEV DynamoDB Control Table:** `solar-fleet-ingestion-control-dev` (Item count: 4)
- **DEV Redshift Database:** `solar_fleet_real_5y`
  - `solar_analytics.dim_site`: 6 rows
  - `solar_analytics.dim_date`: 4748 rows
  - `solar_analytics.dim_equipment`: 18 rows
  - `solar_analytics.fact_plant_daily`: 1798 rows
  - `solar_analytics.fact_generation_interval`: 3421043 rows
  - `solar_analytics.fact_weather_hourly`: 351360 rows (Canonical baseline: 351,360 rows)
  - `solar_analytics.fact_energy_loss`: 1798 rows

---

## 2. Live PROD Resource Inventory

| Category | Resource Name / Identifier | Status / Configuration | Owner / Role | Change Required? |
| :--- | :--- | :--- | :--- | :---: |
| **S3** | `solar-fleet-data-prod-213d3bb7` | SSE-KMS, Versioning Enabled, 2 Deny statements | S3 Service | Stage Glue scripts & packages |
| **KMS** | `alias/solar-fleet-key-prod` (`386a0a26-...`) | Enabled, Key Rotation True | KMS Service | None |
| **IAM** | `solar-fleet-prod-glue-execution-role` | Fortified with ExplicitDenyDevResources | Glue Service | None |
| **IAM** | `solar-fleet-prod-lambda-execution-role` | Fortified with ExplicitDenyDevResources | Lambda Service | None |
| **IAM** | `solar-fleet-prod-stepfunctions-role` | Orchestration execution role | States Service | None |
| **IAM** | `solar-fleet-prod-codebuild-role` | Fortified with ExplicitDenyDevResources | CodeBuild Service | None |
| **IAM** | `solar-fleet-prod-operator-role` | Operational administration role | Account Root | None |
| **IAM** | `solar-fleet-prod-readonly-role` | Read-only analytics consumer role | Account Root | None |
| **DynamoDB** | `solar-fleet-ingestion-control-prod` | `ACTIVE`, `PAY_PER_REQUEST`, 0 items | Ingestion Control | None |
| **DynamoDB** | `solar-fleet-audit-log-prod` | `ACTIVE`, `PAY_PER_REQUEST`, 0 items | Audit Logging | None |
| **Glue Catalog** | `solar_fleet_prod`, `solar_bronze_prod`, `solar_silver_prod`, `solar_gold_prod`, `solar_ops_prod` | 5 PROD databases registered | Glue Data Catalog | None |
| **Glue Jobs** | 13 Jobs (`solar-fleet-*-prod`) | 2 Workers, G.1X, Glue 4.0, Delta Lake | Glue Service | Upload job scripts to S3 |
| **Lambda** | 4 Ingestion Functions (`solar-fleet-*-ingestion-prod`) | Python 3.11, configured with PROD S3 and DynamoDB | Lambda Service | None |
| **Step Functions** | `solar-fleet-pipeline-prod` | `ACTIVE`, ASL workflow with 13 Glue steps | States Service | None |
| **EventBridge** | 3 Rules (`solar-fleet-*-prod`) | `DISABLED`, cron schedules configured | Events Service | Enable upon successful bootstrap |
| **Secrets Manager** | `solar-fleet/nrel-api-key-prod`<br>`solar-fleet/eia-api-key-prod`<br>`solar-fleet/redshift-credentials-prod` | `PLACEHOLDER_PRESENT`, SSE-KMS encrypted | Secrets Manager | Owner credential seeding required |
| **Redshift** | Workgroup: `default-workgroup`<br>Namespace: `default-namespace`<br>Database: `solar_fleet_prod` | Workgroup `AVAILABLE`<br>Database `solar_fleet_prod`: **ABSENT** | Redshift Admin (`admin`) | **Physically create `solar_fleet_prod`** |

---

## 3. Preflight Readiness Assessment

1. **AWS Identity & Region Verification:** PASS (Account: `<AWS_ACCOUNT_ID>`, Region: `us-east-1`, Caller: `arn:aws:iam::<AWS_ACCOUNT_ID>:user/solar-fleet-dev-admin`).
2. **DEV Baseline Invariants:** Documented and verified.
3. **PROD Infrastructure Foundation:** 101 resources deployed and isolated.
4. **Primary Gaps Identified for Resolution:**
   - Physical database `solar_fleet_prod` must be created using authorized admin secret.
   - S3 prefix `scripts/glue/` in `solar-fleet-data-prod-213d3bb7` must be populated with the 13 Glue scripts and `glue_package.zip`.
   - `scripts/run_pipeline.py` must permit `prod` environment and `solar_fleet_prod` target database.
   - External credentials for NREL and EIA are placeholders in Secrets Manager.
