resource "aws_lambda_function" "nsrdb_canary" {
  function_name = "${var.project_name}-nsrdb-canary"
  role          = aws_iam_role.canary_lambda_role.arn
  handler       = "ingestion.nrel_nsrdb.lambda_handler.handler"
  runtime       = "python3.11"
  memory_size   = 512
  timeout       = 300
  kms_key_arn   = var.kms_key_arn

  filename         = "${path.module}/../../../dist/lambda_bundle.zip"
  source_code_hash = filebase64sha256("${path.module}/../../../dist/lambda_bundle.zip")

  environment {
    variables = {
      DATA_LAKE_BUCKET   = var.bucket_name
      ENVIRONMENT        = "prod"
      NREL_SECRET_NAME   = "${var.project_name}/nrel-api-key-prod"
      CONTROL_TABLE_NAME = "${var.project_name}-ingestion-control-prod"
    }
  }

  tags = {
    Project     = "solar-fleet"
    Environment = "canary"
    CanaryScope = "isolated-nsrdb"
  }
}
