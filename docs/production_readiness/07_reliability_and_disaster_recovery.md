# 07 — Reliability & Disaster Recovery Runbook
## Pipeline Resilience, Idempotent Replay, and Incident Response Procedures

---

## 1. Executive Summary

Enterprise data platforms operating at 500 TB scale must be resilient against transient network failures, API outages, partial processing interruptions, and catastrophic regional outages. A failure in a single pipeline step must never leave serving tables partially populated, corrupt historical watermarks, or create duplicate business records.

This runbook establishes the automated fault recovery mechanisms, idempotent replay procedures, and disaster recovery objectives (RPO/RTO) for the platform.

---

## 2. Failure Recovery Scenarios & Mitigations

### Scenario 1: Transient API Ingestion Outage (HTTP 429 / 5xx)
- **Failure Point**: External NREL, NASA, or EIA REST API becomes unavailable or rate-limits requests.
- **Automated Mitigation**:
  - `BaseAPIClient` executes exponential backoff with jitter up to 5 retries.
  - Automatically parses `Retry-After` header when HTTP 429 is encountered.
  - If retries are exhausted, Step Functions catches the exception and isolates the failed task.
  - **DynamoDB Watermark Protection**: Control table watermark is updated **only after** successful S3 raw landing, ensuring subsequent reruns resume exactly where the failure occurred without data gaps.

### Scenario 2: Pipeline Interruption During Silver/Gold Transformation
- **Failure Point**: An AWS Glue job terminates unexpectedly due to executor preemption or resource limits.
- **Automated Mitigation**:
  - Delta Lake ACID transactions ensure partial writes are never committed to the active table snapshot.
  - Uncommitted Parquet part files remain unreferenced by `_delta_log/` and are cleaned up by scheduled Delta `VACUUM`.
  - **Idempotency Guarantee**: All Gold tables use deterministic SHA-256 `record_hash` and primary key merges (`MERGE INTO ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT`). Rerunning a failed job produces identical, duplicate-free results.

### Scenario 3: Redshift COPY or Staging Swap Interruption
- **Failure Point**: Network failure or syntax error during Redshift data warehouse load.
- **Automated Mitigation**:
  - Publication uses dedicated staging tables (`stg_fact_*`).
  - Swaps execute inside an explicit SQL transaction block (`BEGIN TRANSACTION ... COMMIT`).
  - If a failure occurs before `COMMIT`, Redshift automatically issues an atomic `ROLLBACK`. Serving tables remain 100% available with their previous verified snapshot.

---

## 3. Disaster Recovery Objectives & Runbook Procedures

### Key Recovery Metrics
- **Recovery Point Objective (RPO)**: **$\le 1\,\text{hour}$** (Maximum possible data loss in the event of an unrecoverable failure).
- **Recovery Time Objective (RTO)**: **$\le 4\,\text{hours}$** (Time required to completely reprocess and republish the entire lakehouse serving layer).

### Procedure: Full Serving Layer Rebuild from Raw Archive
In the event of a catastrophic corruption of the Gold layer or Redshift database, execute the following recovery procedure:

```bash
# Step 1: Verify raw data lake immutability
aws s3 ls s3://solar-fleet-data-prod-xxxx/raw/ --summarize

# Step 2: Trigger Silver regeneration from Bronze
aws glue start-job-run --job-name solar-fleet-05_silver_standardize-prod
aws glue start-job-run --job-name solar-fleet-06_silver_deduplicate-prod
aws glue start-job-run --job-name solar-fleet-07_silver_enrich-prod

# Step 3: Trigger Gold fact and dimension regeneration
aws glue start-job-run --job-name solar-fleet-08_gold_dimensions-prod
aws glue start-job-run --job-name solar-fleet-09_gold_generation-prod
aws glue start-job-run --job-name solar-fleet-10_gold_energy_loss-prod
aws glue start-job-run --job-name solar-fleet-11_gold_daily_metrics-prod

# Step 4: Re-populate Redshift serving tables via atomic staging swap
python scripts/stage_and_swap_equipment.py
python scripts/deploy_bridge_and_update_views.py
```

### Procedure: Handling Ingestion Checkpoint Drift
1. Inspect `solar-fleet-ingestion-control` DynamoDB table for `source_name` and `dataset_name`.
2. Compare `watermark_date` against the latest S3 prefix in `raw/{source}/`.
3. If drift is detected, rewind the watermark by `overlap_days` (default: 3 days) to initiate safe incremental reconciliation.
