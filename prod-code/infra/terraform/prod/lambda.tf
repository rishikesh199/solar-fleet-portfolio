locals {
  lambdas = {
    "nsrdb" = {
      function_name = "${var.project_name}-nsrdb-ingestion-${var.environment}"
      memory        = 512
      timeout       = 300
      handler       = "ingestion.nrel_nsrdb.lambda_handler.handler"
    }
    "nasa-power" = {
      function_name = "${var.project_name}-nasa-power-ingestion-${var.environment}"
      memory        = 512
      timeout       = 300
      handler       = "ingestion.nasa_power.lambda_handler.handler"
    }
    "eia" = {
      function_name = "${var.project_name}-eia-ingestion-${var.environment}"
      memory        = 512
      timeout       = 300
      handler       = "ingestion.eia.lambda_handler.handler"
    }
    "pvdaq" = {
      function_name = "${var.project_name}-pvdaq-ingestion-${var.environment}"
      memory        = 1024
      timeout       = 600
      handler       = "ingestion.pvdaq.lambda_handler.handler"
    }
    "config-validator" = {
      function_name = "${var.project_name}-config-validator-${var.environment}"
      memory        = 256
      timeout       = 30
      handler       = "ingestion.config_validator.lambda_handler.handler"
    }
  }
}

resource "aws_lambda_function" "ingestion" {
  for_each      = local.lambdas
  function_name = each.value.function_name
  role          = aws_iam_role.lambda_role.arn
  handler       = each.value.handler
  runtime       = "python3.11"
  memory_size   = each.value.memory
  timeout       = each.value.timeout
  kms_key_arn   = aws_kms_key.prod_key.arn

  filename         = "${path.module}/../modules/lambda/lambda_bundle.zip"
  source_code_hash = filebase64sha256("${path.module}/../modules/lambda/lambda_bundle.zip")

  environment {
    variables = merge(
      {
        DATA_LAKE_BUCKET   = aws_s3_bucket.prod_bucket.id
        ENVIRONMENT        = var.environment
        CONTROL_TABLE_NAME = aws_dynamodb_table.ingestion_control.name
        NREL_SECRET_NAME   = aws_secretsmanager_secret.nrel_api_key.name
        EIA_SECRET_NAME    = aws_secretsmanager_secret.eia_api_key.name
        ALERTS_TOPIC_ARN   = aws_sns_topic.alerts.arn
      },
      var.nrel_api_email != "" ? { NREL_API_EMAIL = var.nrel_api_email } : {}
    )
  }

  lifecycle {
    precondition {
      condition     = trimspace(var.nrel_api_email) != "" && !can(regex("gmail\\.com$", lower(trimspace(var.nrel_api_email))))
      error_message = "Refusing to deploy PROD Lambdas without a non-empty corporate/ops nrel_api_email."
    }
  }

  tags = {
    Name        = each.value.function_name
    Environment = var.environment
  }
}

