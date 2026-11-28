# Coordinated Terraform Secret Lifecycle & State Transition Plan (`SEC-09`)

> **Status:** Planned only (NOT executed during local code freeze). Live AWS Secrets Manager secrets already contain updated out-of-band values that **must be preserved**. Do **not** run `terraform state rm` or delete `aws_secretsmanager_secret_version` resource blocks out of order, and do **not** rotate, re-seed, or overwrite existing Secrets Manager values.

## 1. Current Verified State
- **Live AWS Secrets Manager:** Existing secret values in AWS have already been updated out-of-band and must remain untouched.
- **DEV / Root Terraform** ([infra/terraform/modules/secrets_manager/main.tf](infra/terraform/modules/secrets_manager/main.tf), local `infra/terraform/terraform.tfstate*` serial `178`/`173`): defines `aws_secretsmanager_secret` + `aws_secretsmanager_secret_version` (`nrel_api_key_val`, `eia_api_key_val`, `redshift_creds_val`). Local state `secret_string` values are template placeholders (`"placeholder"`, `"Placeholder123!"`).
- **PROD Terraform** ([infra/terraform/prod/secrets.tf](infra/terraform/prod/secrets.tf), local `infra/terraform/prod/terraform.tfstate*` serial `186`/`183`): defines `aws_secretsmanager_secret` + `aws_secretsmanager_secret_version` (`nrel_api_key_val`, `eia_api_key_val`, `redshift_creds_val`). Local state `secret_string` values are template placeholders (`"PROD_PENDING_PROMOTION"`, `"PROD_CREDENTIALS_NOT_SEEDED_UNTIL_CUTOVER"`, `"PLACEHOLDER_NO_FAKE_CREDENTIALS"`).
- **Risk (`SEC-09`):**
  1. Running `terraform apply` before removing `aws_secretsmanager_secret_version` from state and HCL would **overwrite** updated live AWS Secrets Manager values with HCL placeholder strings.
  2. Keeping `aws_secretsmanager_secret_version` in Terraform state risks writing plaintext credentials into `.tfstate` / `.tfstate.backup` on state refresh or future imports.

## 2. Coordinated Execution Sequence (Requires Separate Approval + AWS Access)

### Phase A: Provision Encrypted Remote State & Migrate State Before Any Mutation
1. Provision encrypted remote state backend from [infra/terraform/bootstrap/main.tf](infra/terraform/bootstrap/main.tf) (`S3` bucket with `aws:kms` CMK + public access block + TLS policy, and `DynamoDB` lock table with PITR & CMK).
2. Enable `backend "s3" {}` in root and PROD `versions.tf` using [infra/terraform/prod/backend.hcl.example](infra/terraform/prod/backend.hcl.example), then run:
   - `terraform -chdir=infra/terraform/prod init -backend-config=backend.hcl.example -migrate-state`
   - Repeat for `infra/terraform` with a dedicated state key (`dev/terraform.tfstate`).
3. Only after verifying remote state serials match, remove/quarantine pre-migration local `terraform.tfstate*` and `tfplan*` files offline.

### Phase B: Detach `aws_secretsmanager_secret_version` Without Deleting or Overwriting Live Secrets
*Order matters: remove from Terraform state **first**, then remove resource blocks from HCL so Terraform never plans `destroy`, `update`, or `create` against live secret versions.*

1. Detach secret **version** resources from remote Terraform state (preserving parent `aws_secretsmanager_secret` containers in state and keeping existing updated secret versions intact in AWS):
   ```bash
   # PROD stack
   terraform -chdir=infra/terraform/prod state rm \
     aws_secretsmanager_secret_version.nrel_api_key_val \
     aws_secretsmanager_secret_version.eia_api_key_val \
     aws_secretsmanager_secret_version.redshift_creds_val

   # DEV/Root stack (module.secrets_manager)
   terraform -chdir=infra/terraform state rm \
     module.secrets_manager.aws_secretsmanager_secret_version.nrel_api_key_val \
     module.secrets_manager.aws_secretsmanager_secret_version.eia_api_key_val \
     module.secrets_manager.aws_secretsmanager_secret_version.redshift_creds_val
   ```
2. Remove the `aws_secretsmanager_secret_version` resource blocks from `infra/terraform/prod/secrets.tf` and `infra/terraform/modules/secrets_manager/main.tf`, keeping the `aws_secretsmanager_secret` container resources (`nrel_api_key`, `eia_api_key`, `redshift_creds`) with `kms_key_id`.
3. Run `terraform plan` in both stacks and verify **0 creates, 0 updates, 0 destroys** on Secrets Manager resources before applying any unrelated changes.

### Phase C: Existing Secret Preservation & Read-Only Verification
- **PROHIBITED ACTIONS:**
  - Do **not** rotate external API keys or Redshift passwords.
  - Do **not** re-seed, overwrite, or mutate existing AWS Secrets Manager values (`PutSecretValue`, `UpdateSecret`, `RotateSecret`, or Terraform-managed secret versions).
  - Do **not** run `terraform apply` before Phase B completes (`state rm` + HCL block removal + zero-change plan check).
  - Do **not** enable `aws_secretsmanager_secret_rotation` (`CKV2_AWS_57`) without explicit separate change approval, so existing updated secret versions remain untouched.
- **READ-ONLY VERIFICATION ONLY:**
  - Verify KMS encryption and secret metadata non-destructively with `aws secretsmanager describe-secret`.
  - Run `scripts/verify_prod_credentials.py` in read-only verification mode to confirm active non-placeholder values remain intact without printing or modifying secrets.
