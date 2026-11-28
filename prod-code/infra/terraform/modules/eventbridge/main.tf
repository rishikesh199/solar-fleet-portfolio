resource "aws_cloudwatch_event_rule" "daily_pipeline" {
  name                = "${var.project_name}-daily-pipeline-${var.environment}"
  description         = "Daily pipeline schedule"
  schedule_expression = "cron(0 6 * * ? *)"
  state               = "DISABLED"
}

resource "aws_cloudwatch_event_target" "daily_pipeline" {
  rule      = aws_cloudwatch_event_rule.daily_pipeline.name
  target_id = "StepFunctionsTarget"
  arn       = var.step_functions_sfn_arn
  role_arn  = var.step_functions_role_arn
}

resource "aws_cloudwatch_event_rule" "hourly_health" {
  name                = "${var.project_name}-hourly-health-${var.environment}"
  description         = "Hourly API health check"
  schedule_expression = "cron(0 * * * ? *)"
  state               = "DISABLED"
}

resource "aws_cloudwatch_event_rule" "weekly_maintenance" {
  name                = "${var.project_name}-weekly-maintenance-${var.environment}"
  description         = "Weekly maintenance"
  schedule_expression = "cron(0 2 ? * SUN *)"
  state               = "DISABLED"
}
