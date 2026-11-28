data "aws_region" "current" {}

resource "aws_cloudwatch_dashboard" "main" {
  dashboard_name = "${var.project_name}-dashboard-${var.environment}"
  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric",
        x      = 0,
        y      = 0,
        width  = 12,
        height = 6,
        properties = {
          metrics = [["AWS/States", "ExecutionsFailed", "StateMachineArn", var.sfn_arn]],
          view    = "timeSeries",
          stacked = false,
          region  = data.aws_region.current.region,
          title   = "SFN Failures"
        }
      }
    ]
  })
}

resource "aws_cloudwatch_metric_alarm" "sfn_failure" {
  alarm_name          = "${var.project_name}-sfn-failure-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "1"
  metric_name         = "ExecutionsFailed"
  namespace           = "AWS/States"
  period              = "300"
  statistic           = "Sum"
  threshold           = "0"
  alarm_actions       = [var.sns_alerts_arn]
  dimensions = {
    StateMachineArn = var.sfn_arn
  }
}

resource "aws_cloudwatch_log_group" "lambdas" {
  for_each          = var.lambda_function_names
  name              = "/aws/lambda/${each.value}"
  retention_in_days = 365
  kms_key_id        = var.kms_key_arn
}

resource "aws_cloudwatch_log_group" "glue_jobs" {
  for_each          = toset(var.glue_job_names)
  name              = "/aws-glue/jobs/${each.value}"
  retention_in_days = 365
  kms_key_id        = var.kms_key_arn
}
