locals {
  lambdas = {
    "nsrdb" = {
      memory  = 512
      timeout = 300
      handler = "ingestion.nrel_nsrdb.lambda_handler.handler"
    }
    "nasa-power" = {
      memory  = 512
      timeout = 300
      handler = "ingestion.nasa_power.lambda_handler.handler"
    }
    "eia" = {
      memory  = 512
      timeout = 300
      handler = "ingestion.eia.lambda_handler.handler"
    }
    "pvdaq" = {
      memory  = 1024
      timeout = 600
      handler = "ingestion.pvdaq.lambda_handler.handler"
    }
  }
}

resource "aws_lambda_function" "ingestion" {
  for_each      = local.lambdas
  function_name = "${var.project_name}-${each.key}-ingestion-${var.environment}"
  role          = var.lambda_role_arn
  handler       = each.value.handler
  runtime       = "python3.11"
  memory_size   = each.value.memory
  timeout       = each.value.timeout

  filename         = "${path.module}/lambda_bundle.zip"
  source_code_hash = filebase64sha256("${path.module}/lambda_bundle.zip")
  kms_key_arn      = var.kms_key_arn

  environment {
    variables = merge(
      {
        DATA_LAKE_BUCKET   = var.bucket_name
        ENVIRONMENT        = var.environment
        CONTROL_TABLE_NAME = var.control_table_name != null ? var.control_table_name : "${var.project_name}-ingestion-control-${var.environment}"
        NREL_SECRET_NAME   = "${var.project_name}/nrel-api-key-${var.environment}"
        EIA_SECRET_NAME    = "${var.project_name}/eia-api-key-${var.environment}"
      },
      var.alerts_topic_arn != null && trimspace(var.alerts_topic_arn) != "" ? { ALERTS_TOPIC_ARN = var.alerts_topic_arn } : {},
      var.nrel_api_email != null && trimspace(var.nrel_api_email) != "" ? { NREL_API_EMAIL = var.nrel_api_email } : {}
    )
  }
}
