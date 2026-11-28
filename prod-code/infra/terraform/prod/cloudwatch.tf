# Log groups for PROD Lambdas
resource "aws_cloudwatch_log_group" "lambdas" {
  for_each          = local.lambdas
  name              = "/aws/lambda/${var.project_name}-${each.key}-ingestion-${var.environment}"
  retention_in_days = 365
  kms_key_id        = aws_kms_key.prod_key.arn

  tags = {
    Environment = var.environment
  }
}

# Log groups for PROD Glue jobs
resource "aws_cloudwatch_log_group" "glue_jobs" {
  for_each          = toset(local.jobs)
  name              = "/aws-glue/jobs/${var.project_name}-${each.key}-${var.environment}"
  retention_in_days = 365
  kms_key_id        = aws_kms_key.prod_key.arn

  tags = {
    Environment = var.environment
  }
}

# PROD Pipeline Alarms
resource "aws_cloudwatch_metric_alarm" "sfn_failure" {
  alarm_name          = "${var.project_name}-sfn-failure-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ExecutionsFailed"
  namespace           = "AWS/States"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Triggers when PROD Step Functions pipeline execution fails"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    StateMachineArn = aws_sfn_state_machine.pipeline.arn
  }

  tags = {
    Environment = var.environment
  }
}

resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${var.project_name}-lambda-errors-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 300
  statistic           = "Sum"
  threshold           = 3
  alarm_description   = "Triggers when PROD Lambda errors exceed 3 in 5 minutes"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  tags = {
    Environment = var.environment
  }
}

# Operational Concurrency & Throttling Alarms (Post-Promotion Monitoring)
resource "aws_cloudwatch_metric_alarm" "lambda_unexpected_invocation" {
  for_each            = local.lambdas
  alarm_name          = "${var.project_name}-${each.key}-throttles-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "Throttles"
  namespace           = "AWS/Lambda"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_description   = "Operational safeguard: Triggers if execution throttling occurs on PROD Lambda ${each.key}"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    FunctionName = "${var.project_name}-${each.key}-ingestion-${var.environment}"
  }

  tags = {
    Environment = var.environment
    Guardrail   = "operational-throttling-safeguard"
  }
}

# PROD Dashboard
resource "aws_cloudwatch_dashboard" "main" {
  dashboard_name = "${var.project_name}-prod-overview"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          metrics = [
            ["AWS/States", "ExecutionsSucceeded", "StateMachineArn", aws_sfn_state_machine.pipeline.arn],
            [".", "ExecutionsFailed", ".", "."]
          ]
          period = 300
          stat   = "Sum"
          region = var.aws_region
          title  = "Production Pipeline Executions"
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          metrics = [
            ["AWS/Lambda", "Errors", { stat = "Sum" }],
            [".", "Invocations", { stat = "Sum" }]
          ]
          period = 300
          stat   = "Sum"
          region = var.aws_region
          title  = "Production Lambda Metrics"
        }
      }
    ]
  })
}
