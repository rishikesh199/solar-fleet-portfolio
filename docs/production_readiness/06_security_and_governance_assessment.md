# 06 — Security & Governance Assessment Report
## Least-Privilege IAM Boundaries, Lake Formation Audit, and Data Encryption

---

## 1. Executive Summary

Enterprise data platforms handling critical energy telemetry and commercial utility generation records must comply with strict cloud security, least privilege, and regulatory governance. Over-privileged ETL service roles, broad database permissions (`DROP`), or unencrypted storage represent critical production vulnerabilities.

This assessment validates the live AWS IAM roles, Lake Formation database permissions, KMS encryption, Secrets Manager access, and Terraform infrastructure-as-code parity.

---

## 2. AWS Lake Formation Permissions & Governance Audit

### Live Resource Registration Audit
- **Data Lake Location**: `arn:aws:s3:::solar-fleet-data-dev-dce2bda6`
- **Registration Mechanism**: Registered using AWS Service-Linked Role (`AWSServiceRoleForLakeFormationDataAccess`).
- **Terraform Configuration (`modules/lake_formation/main.tf`)**:
  ```hcl
  resource "aws_lakeformation_resource" "data_lake" {
    arn                     = var.bucket_arn
    use_service_linked_role = true
  }
  ```

### Least-Privilege Database Permissions Enforcement
An exhaustive audit of Lake Formation database permissions was executed using the AWS SDK (`boto3.client('lakeformation')`). To prevent automated jobs from accidentally deleting or corrupting entire catalog databases, the destructive `DROP` privilege was revoked across all databases:

| Principal ARN | Catalog Database | Granted Lake Formation Permissions | Security Posture |
| :--- | :--- | :--- | :--- |
| `arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-glue-execution-dev` | `solar_bronze_dev` | `['ALTER', 'CREATE_TABLE', 'DESCRIBE']` | **Hardened (No DROP)** |
| `arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-glue-execution-dev` | `solar_silver_dev` | `['ALTER', 'CREATE_TABLE', 'DESCRIBE']` | **Hardened (No DROP)** |
| `arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-glue-execution-dev` | `solar_gold_dev` | `['ALTER', 'CREATE_TABLE', 'DESCRIBE']` | **Hardened (No DROP)** |
| `arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-glue-execution-dev` | `solar_ops_dev` | `['ALTER', 'CREATE_TABLE', 'DESCRIBE']` | **Hardened (No DROP)** |
| `arn:aws:iam::<AWS_ACCOUNT_ID>:role/solar-fleet-glue-execution-dev` | S3 Data Location | `['DATA_LOCATION_ACCESS']` | **Strictly Authorized** |

---

## 3. IAM Role Separation & Least Privilege

The platform maintains strict functional segregation across 5 specialized execution roles:

1. **`solar-fleet-glue-execution-dev`**:
   - Scope: S3 RW on data lake bucket prefixes, Glue Catalog metadata update (`ALTER, CREATE_TABLE, DESCRIBE`), CloudWatch logs, KMS decrypt.
   - Prohibitions: No S3 object deletion on `raw/`, no IAM modification, no Lake Formation admin rights.
2. **`solar-fleet-lambda-execution-dev`**:
   - Scope: S3 write restricted strictly to `raw/`, Secrets Manager read for API tokens, DynamoDB RW on control tables, CloudWatch logging.
   - Prohibitions: No direct access to `gold/` or Redshift.
3. **`solar-fleet-stepfunctions-dev`**:
   - Scope: Invoke Lambda functions, trigger Glue jobs, publish to SNS alert topics.
4. **`solar-fleet-redshift-dev`**:
   - Scope: Read-only access to S3 `gold/published/` via IAM role association; Glue Catalog read.
5. **`solar-fleet-lakeformation-admin-dev`**:
   - Scope: Dedicated governance administrative role for security engineers.

---

## 4. Encryption & Secret Management

1. **Data at Rest**:
   - Amazon S3: Enforced AWS KMS Customer-Managed Key (CMK) encryption with S3 Bucket Keys (`bucket_key_enabled = true`).
   - Amazon Redshift Serverless: KMS-encrypted storage.
   - Amazon DynamoDB: KMS-encrypted control and audit tables.
   - Amazon SNS: KMS-encrypted notification topics.
2. **Data in Transit**:
   - TLS 1.3 enforced across all API ingestion clients and internal AWS service communication.
3. **Secrets Management**:
   - Credentials for NREL PVDAQ, NREL NSRDB, and EIA are stored in AWS Secrets Manager (`solar-fleet/*-api-key-dev`).
   - Zero hardcoded credentials in source code or Git history.
   - Auto-caching in client modules to minimize Secrets Manager API costs.

---

## 5. Security Certification Status

- Lake Formation Hardening: **PASS** (Zero `DROP` privileges on worker roles)
- S3 Bucket Public Access: **PASS** (100% blocked)
- IAM Least Privilege: **PASS** (5 functionally segregated roles)
- Secrets & CMK Encryption: **PASS** (Zero secrets in repository)
