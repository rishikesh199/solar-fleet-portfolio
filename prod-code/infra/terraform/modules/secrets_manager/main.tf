resource "aws_secretsmanager_secret" "nrel_api_key" {
  name       = "${var.project_name}/nrel-api-key-${var.environment}"
  kms_key_id = var.kms_key_arn
}

resource "aws_secretsmanager_secret_version" "nrel_api_key_val" {
  secret_id     = aws_secretsmanager_secret.nrel_api_key.id
  secret_string = "placeholder"
}

resource "aws_secretsmanager_secret" "eia_api_key" {
  name       = "${var.project_name}/eia-api-key-${var.environment}"
  kms_key_id = var.kms_key_arn
}

resource "aws_secretsmanager_secret_version" "eia_api_key_val" {
  secret_id     = aws_secretsmanager_secret.eia_api_key.id
  secret_string = "placeholder"
}

resource "aws_secretsmanager_secret" "redshift_creds" {
  name       = "${var.project_name}/redshift-credentials-${var.environment}"
  kms_key_id = var.kms_key_arn
}

resource "aws_secretsmanager_secret_version" "redshift_creds_val" {
  secret_id     = aws_secretsmanager_secret.redshift_creds.id
  secret_string = jsonencode({ username = "admin", password = "Placeholder123!" })
}
