resource "aws_cloudwatch_event_rule" "daily_pipeline" {
  name                = "${var.project_name}-daily-pipeline-${var.environment}"
  description         = "Daily pipeline schedule for PROD (Runs daily at 6:00 AM IST / 00:30 UTC; DISABLED until Nov 9)"
  schedule_expression = "cron(30 0 * * ? *)"
  state               = "DISABLED"

  tags = {
    Name        = "${var.project_name}-daily-pipeline-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_cloudwatch_event_target" "daily_pipeline" {
  rule      = aws_cloudwatch_event_rule.daily_pipeline.name
  target_id = "StepFunctionsTarget"
  arn       = aws_sfn_state_machine.pipeline.arn
  role_arn  = aws_iam_role.eventbridge_role.arn

  retry_policy {
    maximum_event_age_in_seconds = 3600
    maximum_retry_attempts       = 2
  }

  dead_letter_config {
    arn = aws_sqs_queue.eventbridge_dlq.arn
  }
}

resource "aws_sqs_queue" "eventbridge_dlq" {
  name                      = "${var.project_name}-eventbridge-dlq-${var.environment}"
  message_retention_seconds = 1209600 # 14 days
  kms_master_key_id         = aws_kms_key.prod_key.arn

  tags = {
    Name        = "${var.project_name}-eventbridge-dlq-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_cloudwatch_event_rule" "hourly_health" {
  name                = "${var.project_name}-hourly-health-${var.environment}"
  description         = "Hourly API health check for PROD (DISABLED by default)"
  schedule_expression = "cron(0 * * * ? *)"
  state               = "DISABLED"

  tags = {
    Name        = "${var.project_name}-hourly-health-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_cloudwatch_event_rule" "weekly_maintenance" {
  name                = "${var.project_name}-weekly-maintenance-${var.environment}"
  description         = "Weekly maintenance for PROD (DISABLED by default)"
  schedule_expression = "cron(0 2 ? * SUN *)"
  state               = "DISABLED"

  tags = {
    Name        = "${var.project_name}-weekly-maintenance-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_cloudwatch_event_rule" "sfn_execution_failure" {
  name        = "${var.project_name}-sfn-execution-failure-${var.environment}"
  description = "Execution-level Step Functions monitoring catching FAILED, TIMED_OUT, and ABORTED runs (covers States.Timeout/execution errors missed by Catch)"

  event_pattern = jsonencode({
    source      = ["aws.states"]
    detail-type = ["Step Functions Execution Status Change"]
    detail = {
      status = ["FAILED", "TIMED_OUT", "ABORTED"]
      stateMachineArn = [
        aws_sfn_state_machine.pipeline.arn,
        aws_sfn_state_machine.annual_nsrdb.arn,
        aws_sfn_state_machine.maintenance.arn
      ]
    }
  })

  tags = {
    Name        = "${var.project_name}-sfn-execution-failure-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_cloudwatch_event_target" "sfn_execution_failure_sns" {
  rule      = aws_cloudwatch_event_rule.sfn_execution_failure.name
  target_id = "SendSFNFailureToSNSAlerts"
  arn       = aws_sns_topic.alerts.arn

  retry_policy {
    maximum_event_age_in_seconds = 3600
    maximum_retry_attempts       = 3
  }

  dead_letter_config {
    arn = aws_sqs_queue.eventbridge_dlq.arn
  }

  input_transformer {
    input_paths = {
      stateMachineArn = "$.detail.stateMachineArn"
      executionArn    = "$.detail.executionArn"
      status          = "$.detail.status"
      stopDate        = "$.detail.stopDate"
    }
    input_template = "\"[ALERT] Step Functions execution <status> | StateMachine=<stateMachineArn> | Execution=<executionArn> | StopEpochMs=<stopDate>\""
  }
}

