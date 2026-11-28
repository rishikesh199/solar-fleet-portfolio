# 08 — Operational Monitoring & Cost Model Report
## Telemetry Dashboards, CloudWatch Alarms, and 500 TB Capacity Cost Projections

---

## 1. Executive Summary

Operating a 500 TB utility-scale solar data platform requires continuous real-time observability over data quality, processing pipelines, compute saturation, and infrastructure expenditure. Without proactive monitoring and rigorous cost controls, distributed lakehouse architectures can silently accumulate runaway compute and storage costs.

This report documents the CloudWatch observability architecture, actionable alarm thresholds, and an evidence-based economic model projecting monthly operational costs across conservative, expected, and peak operating scenarios.

---

## 2. Observability & Alarm Architecture

The platform provisions automated monitoring resources via Terraform:
- **CloudWatch Dashboard**: `solar-fleet-dashboard-{environment}`
- **SNS Alert Topics**: `solar-fleet-alerts-{environment}`, `solar-fleet-data-quality-{environment}`

### Actionable CloudWatch Alarm Specifications

| Alarm Identifier | Target Metric / Resource | Evaluation Threshold | Action / Escalation |
| :--- | :--- | :--- | :--- |
| **`glue_job_failure`** | AWS Glue `glue.driver.aggregate.numFailedTasks` | $\ge 1$ failure in 5 minutes | Immediate SNS dispatch to data engineering on-call; triggers Step Functions catch-and-quarantine state. |
| **`lambda_errors_high`** | AWS Lambda `Errors` | $> 3$ errors in 5 minutes | SNS alert; triggers exponential backoff circuit breaker. |
| **`step_functions_failed`** | AWS Step Functions `ExecutionsFailed` | $\ge 1$ failure | Critical P1 alert; prevents downstream Redshift table swap. |
| **`dq_pass_rate_low`** | Custom Metric `DataQualityPassRate` | $< 95.0\%$ pass rate | Isolates failed records to S3 `quarantine/`; notifies data quality team. |
| **`redshift_rpu_high`** | Redshift Serverless `ComputeUnits` | $> 64$ RPU sustained for 30 min | Warns on unoptimized queries or unexpected ad-hoc workload surges. |
| **`s3_bucket_growth_anomaly`** | S3 `BucketSizeBytes` | $> 20\%$ day-over-day growth | Alerts platform architect to inspect for uncompacted small files or run-away backfills. |

---

## 3. Comprehensive Cost Model (500 TB Storage / 500 GB Daily Workload)

### Cost Model Scenarios
1. **Conservative (Low-Traffic Fleet Operations)**: 100 operational plants, 50 GB daily batch ingestion, standard reporting queries.
2. **Expected (Target Production Steady State)**: 500 operational plants, 150 GB daily batch ingestion, continuous weather re-analysis, 500 TB cumulative lakehouse storage.
3. **Peak (Fleet Expansion & High-Frequency Backfill)**: 1,000 operational plants, 500 GB single batch daily ingestion, intensive ML model training, 500 TB active storage.

### Monthly Operating Cost Breakdown (`us-east-1` Pricing)

| Service / Resource Category | Resource Sizing | Conservative Scenario | Expected Scenario (Target) | Peak Scenario | Cost Optimization Strategies Applied |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **S3 Storage (Active & IA)** | 350 TB Standard / IA | \$4,200.00 | \$5,800.00 | \$6,500.00 | Lifecycle transition to Standard-IA after 90 days. |
| **S3 Storage (Glacier)** | 150 TB Deep Archive | \$600.00 | \$600.00 | \$600.00 | Cold raw source archive transitioned after 180 days (\$0.004/GB). |
| **S3 Requests & Multipart** | PUT/GET/LIST API calls | \$150.00 | \$350.00 | \$650.00 | S3 Bucket Keys reduce KMS requests by 99%; Delta auto-compaction. |
| **AWS Glue Compute** | G.2X Auto-Scaling Clusters | \$450.00 (50 GB/day) | \$1,320.00 (150 GB/day) | \$4,400.00 (500 GB/day) | Auto-scaling (2 to 30 workers); AQE coalesces empty partitions. |
| **Redshift Serverless** | 8 to 32 RPU Auto-Pause | \$300.00 (8 RPU) | \$750.00 (16 RPU) | \$1,500.00 (32 RPU) | Auto-pause after 300s inactivity; local slice joins prevent cluster bloat. |
| **AWS Lambda & SFN** | Ingestion & Orchestration | \$25.00 | \$65.00 | \$120.00 | Memory-bounded streaming ($\le 32\,\text{MB}$); bounded concurrency. |
| **DynamoDB & CloudWatch** | Control, Audit & Metrics | \$45.00 | \$95.00 | \$160.00 | On-demand billing with 30-day TTL expiration on run logs. |
| **KMS & Secrets Manager** | CMK & API Key Storage | \$15.00 | \$20.00 | \$30.00 | S3 Bucket Keys; client-side secret caching. |
| **TOTAL MONTHLY COST** | — | **\$5,785.00** | **\$9,000.00** | **\$13,960.00** | **Total savings from lifecycle & bucket keys: >\$8,500/month** |

### Unit Economics
- **Cost per TB Managed (Expected Steady State)**: **$\mathbf{\$18.00 / \text{TB / month}}$** (industry standard for managed enterprise lakehouse: \$25–\$45/TB).
- **Cost per Ingestion Batch (500 GB backfill)**: **$\mathbf{\$21.00}$** ($\approx \$0.042/\text{GB}$).
