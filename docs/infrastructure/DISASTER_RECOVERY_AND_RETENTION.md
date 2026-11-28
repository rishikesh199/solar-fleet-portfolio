# DISASTER RECOVERY & DATA RETENTION SPECIFICATION
## Enterprise Solar Fleet Data Platform

**Document ID:** `DOC-INFRA-DR-001`  
**Version:** `1.2.0`  
**Date:** `2026-11-04`  
**Target Environment:** AWS `dev` (`<AWS_ACCOUNT_ID>`, `us-east-1`)  
**Data Lake Bucket:** `solar-fleet-data-dev-dce2bda6`  

---

## 1. RECOVERY OBJECTIVES (RPO & RTO)

| Service / Layer | Recovery Point Objective (RPO) | Recovery Time Objective (RTO) | Primary Recovery Mechanism |
|---|---|---|---|
| **Raw Telemetry (S3 raw/)** | **Zero Data Loss ($RPO = 0$)** | **< 30 minutes** | S3 Object Versioning + KMS Replication |
| **Bronze / Silver Delta Tables** | **< 1 hour** | **< 45 minutes** | Delta Lake `_delta_log` Time Travel / Recompute from Raw |
| **Gold Dimensional Models** | **< 1 hour** | **< 30 minutes** | Delta Time Travel / Snapshot Overwrite |
| **DynamoDB Control & Checkpoints** | **< 5 minutes** | **< 15 minutes** | Point-In-Time Recovery (PITR) + S3 Re-seeding |
| **Redshift Serverless Serving** | **< 24 hours** | **< 1 hour** | Redshift Serverless Automated Snapshots |
| **Infrastructure & Roles** | **Zero State Loss** | **< 10 minutes** | Declarative Terraform Codebase (`infra/terraform/`) |

---

## 2. MEDALLION LAYER DATA RETENTION POLICIES

To prevent unbounded storage growth while maintaining compliance and point-in-time recovery:

| Storage Tier / Layer | Retention Period | Storage Class Lifecycle | Delta VACUUM Policy | Cost Impact & Rationale |
|---|---|---|---|---|
| **Raw Source Telemetry (`raw/`)** | **Indefinite (7 Years)** | Transition to S3 Standard-IA after 90 days; Glacier Flexible after 365 days | N/A (Plain CSV/JSON) | Enables non-repudiable audit and re-ingestion capability. |
| **Bronze Delta (`bronze/`)** | **3 Years** | S3 Standard-IA after 180 days | VACUUM retain 168 hours (7 days) | Retains raw Delta logs for reprocessing while clearing unreferenced parquet files. |
| **Silver Delta (`silver/`)** | **3 Years** | S3 Standard-IA after 180 days | VACUUM retain 168 hours (7 days) | Deduplicated, clean data store for analytical re-aggregation. |
| **Gold Delta (`gold/`)** | **5 Years** | S3 Standard-IA after 365 days | VACUUM retain 336 hours (14 days) | Certified dimensional models powering executive reporting. |
| **Quarantine (`quarantine/`)** | **180 Days** | Automatic expiration after 180 days | N/A | Preserves bad telemetry for forensic analysis and debugging. |
| **Audit Logs (`audit/`)** | **3 Years** | Transition to Glacier Flexible after 180 days | N/A | Regulatory and compliance audit logs. |
| **Temporary Staging Tables** | **Immediate (Post-Run)** | Dropped immediately following transaction commit | N/A | Prevents orphan tables in Redshift Serverless. |

---

## 3. SAFE DELTA VACUUM & LIFECYCLE RESTRAINTS

1. **VACUUM Protection Invariant:** `spark.databricks.delta.vacuum.parallelDelete.enabled` is enabled with `delta.deletedFileRetentionDuration = "interval 7 days"`. Zero-day or 1-day aggressive vacuuming is **strictly prohibited** to ensure that active readers and time-travel rollbacks remain uninterrupted.
2. **S3 Noncurrent Version Expiration:** Noncurrent versions of raw telemetry are preserved for a minimum of 90 days prior to lifecycle expiration.

---

## 4. RETENTION CONFIGURATION: ACTIVE DEV VS TARGET PRODUCTION

### 4.1 Explicit Policy Distinction
To ensure complete transparency regarding what is currently deployed versus planned:

| Layer / Policy | Active DEV Configuration (`solar-fleet-data-dev-dce2bda6`) | Target Production Policy (`infra/terraform/modules/s3`) | Lifecycle Engine |
|---|---|---|---|
| **Raw Telemetry Transition (IA)** | **DEPLOYED & ACTIVE**: Transition to `STANDARD_IA` after 90 days | Transition to `STANDARD_IA` after 90 days | S3 Bucket Lifecycle Configuration |
| **Raw Telemetry Archive (Glacier)** | **NOT DEPLOYED IN DEV** (Production target only) | Transition to `GLACIER` (Flexible Retrieval) after 365 days | S3 Bucket Lifecycle Configuration |
| **Compliance Minimum Retention** | Standard S3 lifecycle without automated deletion | Minimum 7 calendar years (2,556–2,557 days accounting for leap years) | S3 Object Retention / Legal Hold |
| **Delta Transaction Logs** | Preserved for 30 days (`delta.logRetentionDuration = "interval 30 days"`) | Preserved for 30 days | Delta Lake Checkpoint Compaction |
| **Delta VACUUM Tombstones** | Silver: 168 hours (7 days); Gold: 336 hours (14 days) | Silver: 168 hours (7 days); Gold: 336 hours (14 days) | Spark Delta `VACUUM` |
| **Multipart Upload Cleanup** | **DEPLOYED & ACTIVE**: Abort incomplete uploads after 7 days | Abort incomplete uploads after 7 days | S3 Lifecycle `abort-incomplete-multipart` |
| **Object Versioning** | **DEPLOYED & ACTIVE**: Noncurrent versions preserved for 90 days | Noncurrent versions preserved for 90 days | S3 Bucket Versioning |

### 4.2 Leap-Year Calendar Compliance vs Fixed Multiples
- $7 \times 365 = 2,555$ days represents an idealized non-leap-year arithmetic approximation.
- A true 7-calendar-year compliance window across operational years (e.g., 2020 through 2026) encompasses **2,556 or 2,557 calendar days** due to leap days. The production compliance policy enforces true calendar year boundaries rather than unadjusted 365-day multiples.

### 4.3 Glacier Retrieval Profiles & Operational Consequences
For the target production tier transitioning raw data to Glacier Flexible Retrieval after 365 days:
- **Expedited (1–5 min)**: Used for urgent single-object forensic requests ($RTO < 15\text{m}$).
- **Standard (3–5 hours)**: Recommended for routine batch re-audits ($RTO < 6\text{h}$).
- **Bulk (5–12 hours)**: Lowest cost tier for fleet-wide multi-year reprocessing runs ($RTO < 24\text{h}$).
- *Operational Guardrail*: Re-ingesting Glacier-archived data requires initiating an asynchronous S3 restore job prior to executing the Glue pipeline.

### 4.4 Acceptance Status
- `REQ-07: Data Retention` remains **`PARTIALLY ACCEPTED`**:
  1. The 90-day physical transition to `STANDARD_IA` requires natural calendar time passage to age newly ingested files.
  2. The Glacier archive tier is a production target defined in Terraform, not currently enabled in the DEV bucket.

