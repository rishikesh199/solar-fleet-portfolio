# SECURITY, COMPLIANCE & GOVERNANCE ARCHITECTURE
## Enterprise Solar Fleet Data Platform

**Document ID:** `DOC-INFRA-SEC-001`  
**Version:** `1.2.0`  
**Date:** `2026-11-04`  
**Target Environment:** AWS `dev` (`<AWS_ACCOUNT_ID>`, `us-east-1`)  
**Security Classification:** Highly Confidential / Enterprise Analytical Telemetry  

---

## 1. LEAST-PRIVILEGE IAM ACCESS MODEL

Broad administrative policies (e.g. `AdministratorAccess`) are strictly prohibited. The platform isolates privileges into distinct service execution roles managed via Terraform:

| Service / Role Name | Trust Principal | Key Permissions Granted | Resource Boundary Constraints |
|---|---|---|---|
| **`solar-fleet-glue-execution-dev`** | `glue.amazonaws.com` | S3 read/write, KMS decrypt/generate, SecretsManager get, CloudWatch logs, Lake Formation access | Data lake bucket `solar-fleet-data-dev-*`, secret `solar-fleet/*` |
| **`solar-fleet-lambda-execution-dev`** | `lambda.amazonaws.com` | S3 put (`raw/*` only), DynamoDB read/write, SecretsManager get, KMS decrypt, CloudWatch logs | S3 raw prefix only; DynamoDB tables `solar-fleet-*` |
| **`solar-fleet-stepfunctions-dev`** | `states.amazonaws.com` | Lambda invoke, Glue job start/get, SNS publish, CloudWatch logs | Functions `solar-fleet-*-dev`, Glue jobs `solar-fleet-*-dev` |
| **`solar-fleet-redshift-dev`** | `redshift.amazonaws.com` | S3 read (`gold/*` only), Glue Catalog read | Read-only access to S3 gold prefix and Glue catalog |
| **`solar-fleet-codebuild-dev`** | `codebuild.amazonaws.com` | CloudWatch logs, S3 read/write (build staging), ECR public pull | Dedicated private build prefix only |

---

## 2. CRYPTOGRAPHIC ENCRYPTION (AT-REST & IN-TRANSIT)

1. **Storage at Rest (S3 Data Lake):**
   - Enforced customer-managed AWS KMS key: `alias/solar-fleet-s3-dev`.
   - Annual automatic key rotation enabled.
   - S3 Bucket Policy denies unencrypted uploads (`s3:x-amz-server-side-encryption` header enforcement).
2. **DynamoDB at Rest:**
   - Server-side encryption enabled using AWS KMS.
3. **Secrets Management:**
   - External source API keys (NREL, EIA) and Redshift database credentials reside exclusively in AWS Secrets Manager (`solar-fleet/*-dev`), encrypted via KMS.
   - Secret retrieval occurs in-memory at execution time; zero credentials written to disk or logs.
4. **Data in Transit:**
   - Strict TLS 1.2+ enforced on all external REST API ingestion and S3 object transfers via HTTPS.

---

## 3. LAKE FORMATION GOVERNANCE & S3 HARDENING

- **Public Access Prevention:** Amazon S3 Block Public Access is enabled at both the account level and bucket level (`BlockPublicAcls = true`, `IgnorePublicAcls = true`, `BlockPublicPolicy = true`, `RestrictPublicBuckets = true`).
- **Lake Formation Data Lake Registration:** `s3://solar-fleet-data-dev-dce2bda6` is registered under AWS Lake Formation (`module.lake_formation`).
- **Database & Table Grants:** Granular permissions granted to `solar-fleet-glue-execution-dev` and `solar-fleet-redshift-dev` for databases `solar_bronze_dev`, `solar_silver_dev`, and `solar_gold_dev`.
- **Zero Secrets In Source Code:** Verified via static code scanning; all secrets are retrieved dynamically via `glue.utils.secrets`.
