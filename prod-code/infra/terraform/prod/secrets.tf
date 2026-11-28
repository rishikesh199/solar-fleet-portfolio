# Secret values/versions are managed out-of-band in AWS Secrets Manager (SEC-09).
# Placeholder aws_secretsmanager_secret_version resources were detached from PROD state and HCL
# so Terraform never overwrites or replaces live updated secret values.

resource "aws_secretsmanager_secret" "nrel_api_key" {
  name       = "${var.project_name}/nrel-api-key-${var.environment}"
  kms_key_id = aws_kms_key.prod_key.arn

  tags = {
    Name        = "${var.project_name}/nrel-api-key-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_secretsmanager_secret" "eia_api_key" {
  name       = "${var.project_name}/eia-api-key-${var.environment}"
  kms_key_id = aws_kms_key.prod_key.arn

  tags = {
    Name        = "${var.project_name}/eia-api-key-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_secretsmanager_secret" "redshift_creds" {
  name       = "${var.project_name}/redshift-credentials-${var.environment}"
  kms_key_id = aws_kms_key.prod_key.arn

  tags = {
    Name        = "${var.project_name}/redshift-credentials-${var.environment}"
    Environment = var.environment
  }
}
