# ==============================================================================
# Weekly Delta Lake Maintenance Infrastructure (PROD)
# ==============================================================================

resource "aws_cloudwatch_log_group" "maintenance_glue" {
  name              = "/aws-glue/jobs/${var.project_name}-maintenance-${var.environment}"
  retention_in_days = 365
  kms_key_id        = aws_kms_key.prod_key.arn

  tags = {
    Environment = var.environment
    Service     = "maintenance"
  }
}

resource "aws_glue_job" "maintenance" {
  name                   = "${var.project_name}-maintenance-${var.environment}"
  role_arn               = aws_iam_role.glue_role.arn
  security_configuration = aws_glue_security_configuration.prod_glue.name
  glue_version           = "4.0"
  worker_type            = "G.1X"
  number_of_workers      = 2
  timeout                = 120
  max_retries            = 0

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    script_location = "s3://${aws_s3_bucket.prod_bucket.id}/scripts/glue/maintenance.py"
    python_version  = "3"
  }

  default_arguments = {
    "--environment"      = var.environment
    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
    "--extra-py-files"   = "s3://${aws_s3_bucket.prod_bucket.id}/scripts/glue/glue_package.zip"
    "--datalake-formats" = "delta"
  }

  tags = {
    Name        = "${var.project_name}-maintenance-${var.environment}"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

resource "aws_sfn_state_machine" "maintenance" {
  name     = "${var.project_name}-maintenance-${var.environment}"
  role_arn = aws_iam_role.stepfunctions_role.arn

  definition = jsonencode({
    Comment = "Enterprise Solar Fleet Production Weekly Delta Lake Maintenance Orchestrator",
    StartAt = "RunMaintenanceJob",
    States = {
      RunMaintenanceJob = {
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          "JobName" = aws_glue_job.maintenance.name,
          "Arguments" = {
            "--environment"      = var.environment,
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
          }
        },
        Catch = [{
          ErrorEquals = ["States.ALL"],
          ResultPath  = "$.maintenance_error",
          Next        = "MaintenanceFailureAlert"
        }],
        Next = "MaintenanceSuccessAlert"
      },
      MaintenanceSuccessAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          "TopicArn"  = aws_sns_topic.alerts.arn,
          "Subject"   = "PROD Weekly Delta Lake Maintenance Succeeded",
          "Message.$" = "States.Format('Weekly Delta maintenance completed successfully. Run: {}', $.JobRunId)"
        },
        End = true
      },
      MaintenanceFailureAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          "TopicArn"  = aws_sns_topic.alerts.arn,
          "Subject"   = "PROD Weekly Delta Lake Maintenance FAILED",
          "Message.$" = "States.Format('Weekly Delta maintenance failed: {}', $.maintenance_error)"
        },
        Next = "MaintenanceFailed"
      },
      MaintenanceFailed = {
        Type  = "Fail",
        Cause = "Weekly Delta Lake maintenance failed"
      }
    }
  })

  tags = {
    Name        = "${var.project_name}-maintenance-${var.environment}"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}
