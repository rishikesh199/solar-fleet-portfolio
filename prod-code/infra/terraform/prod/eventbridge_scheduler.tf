# ==============================================================================
# EventBridge Scheduler Schedules & IAM Role (PROD)
# ==============================================================================

resource "aws_iam_role" "scheduler_role" {
  name = "${var.project_name}-prod-scheduler-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = {
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

resource "aws_iam_role_policy" "scheduler_prod_permissions" {
  name = "scheduler-prod-stepfunctions-trigger"
  role = aws_iam_role.scheduler_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "StartStepFunctionsExecutions"
        Effect = "Allow"
        Action = ["states:StartExecution"]
        Resource = [
          aws_sfn_state_machine.pipeline.arn,
          aws_sfn_state_machine.maintenance.arn,
          aws_sfn_state_machine.annual_nsrdb.arn
        ]
      },
      {
        Sid      = "InvokePreflightValidatorLambda"
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = [aws_lambda_function.ingestion["config-validator"].arn]
      }
    ]
  })
}

# 1. Daily Production Pipeline Schedule (06:00 Asia/Kolkata starting Jan 1, 2027)
resource "aws_scheduler_schedule" "daily_pipeline" {
  name                         = "${var.project_name}-daily-pipeline-${var.environment}"
  description                  = "Daily production pipeline trigger at 06:00 Asia/Kolkata starting Jan 1, 2027"
  kms_key_arn                  = aws_kms_key.prod_key.arn
  schedule_expression          = "cron(0 6 * * ? *)"
  schedule_expression_timezone = "Asia/Kolkata"
  start_date                   = "2027-01-01T00:00:00Z"
  state                        = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.pipeline.arn
    role_arn = aws_iam_role.scheduler_role.arn

    input = jsonencode({
      time           = "<aws.scheduler.scheduled-time>"
      execution_mode = "standard"
    })

    retry_policy {
      maximum_event_age_in_seconds = 3600
      maximum_retry_attempts       = 2
    }
  }
}

# 2. Weekly Delta Lake Maintenance Schedule (Sundays 23:00 Asia/Kolkata starting Jan 2027)
resource "aws_scheduler_schedule" "weekly_maintenance" {
  name                         = "${var.project_name}-weekly-maintenance-${var.environment}"
  description                  = "Weekly Delta Lake maintenance trigger on Sundays at 23:00 Asia/Kolkata starting Jan 2027"
  kms_key_arn                  = aws_kms_key.prod_key.arn
  schedule_expression          = "cron(0 23 ? * SUN *)"
  schedule_expression_timezone = "Asia/Kolkata"
  start_date                   = "2027-01-01T00:00:00Z"
  state                        = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.maintenance.arn
    role_arn = aws_iam_role.scheduler_role.arn

    input = jsonencode({
      time = "<aws.scheduler.scheduled-time>"
    })

    retry_policy {
      maximum_event_age_in_seconds = 3600
      maximum_retry_attempts       = 1
    }
  }
}

# 3. Annual NSRDB Schedule (January 1 at 23:00 Asia/Kolkata starting Jan 1, 2027)
resource "aws_scheduler_schedule" "annual_nsrdb" {
  name                         = "${var.project_name}-annual-nsrdb-${var.environment}"
  description                  = "Dedicated annual NSRDB trigger on Jan 1 at 23:00 Asia/Kolkata starting Jan 1, 2027"
  kms_key_arn                  = aws_kms_key.prod_key.arn
  schedule_expression          = "cron(0 23 1 1 ? *)"
  schedule_expression_timezone = "Asia/Kolkata"
  start_date                   = "2027-01-01T15:00:00Z"
  state                        = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.annual_nsrdb.arn
    role_arn = aws_iam_role.scheduler_role.arn

    input = jsonencode({
      time = "<aws.scheduler.scheduled-time>"
    })

    retry_policy {
      maximum_event_age_in_seconds = 86400
      maximum_retry_attempts       = 1
    }
  }
}

# 4. API Preflight Verification Schedule (Dec 30, 2026 06:00 Asia/Kolkata; import before apply)
resource "aws_scheduler_schedule" "api_preflight" {
  name                         = "${var.project_name}-api-preflight-${var.environment}"
  description                  = "Non-mutating 4-source API preflight check before Jan 1, 2027 cutover"
  kms_key_arn                  = aws_kms_key.prod_key.arn
  schedule_expression          = "at(2026-12-30T06:00:00)"
  schedule_expression_timezone = "Asia/Kolkata"
  state                        = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.ingestion["config-validator"].arn
    role_arn = aws_iam_role.scheduler_role.arn

    input = jsonencode({
      workflow    = "api_preflight"
      publish_sns = true
    })

    retry_policy {
      maximum_event_age_in_seconds = 3600
      maximum_retry_attempts       = 1
    }
  }
}
