resource "aws_cloudwatch_log_group" "codebuild" {
  name              = "/aws/codebuild/${var.project_name}-glue4-validation-${var.environment}"
  retention_in_days = 365
  kms_key_id        = aws_kms_key.prod_key.arn

  tags = {
    Environment = var.environment
  }
}

resource "aws_codebuild_project" "glue4_validation" {
  name          = "${var.project_name}-glue4-validation-${var.environment}"
  description   = "Cloud execution environment for official AWS Glue 4.0 Docker test validation (PROD)"
  service_role  = aws_iam_role.codebuild_role.arn
  build_timeout = 30

  artifacts {
    type = "NO_ARTIFACTS"
  }

  environment {
    compute_type                = "BUILD_GENERAL1_MEDIUM"
    image                       = "aws/codebuild/standard:7.0"
    type                        = "LINUX_CONTAINER"
    privileged_mode             = true
    image_pull_credentials_type = "CODEBUILD"
  }

  source {
    type     = "S3"
    location = "${aws_s3_bucket.prod_bucket.id}/builds/source/source_bundle.zip"
  }

  logs_config {
    cloudwatch_logs {
      group_name = aws_cloudwatch_log_group.codebuild.name
      status     = "ENABLED"
    }
  }

  tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
    Purpose     = "glue4-cloud-validation-prod"
  }
}
