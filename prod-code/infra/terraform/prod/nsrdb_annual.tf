# ==============================================================================
# Dedicated Annual NSRDB Step Functions Workflow (PROD)
# ==============================================================================

resource "aws_sfn_state_machine" "annual_nsrdb" {
  name     = "${var.project_name}-nsrdb-annual-${var.environment}"
  role_arn = aws_iam_role.stepfunctions_role.arn

  definition = jsonencode({
    Comment = "Enterprise Solar Fleet Production Dedicated Annual NSRDB Orchestrator",
    StartAt = "DeriveTargetYearAndCheckAvailability",
    States = {
      DeriveTargetYearAndCheckAvailability = {
        Type     = "Task",
        Resource = "arn:aws:states:::lambda:invoke",
        Parameters = {
          "FunctionName" = "${var.project_name}-config-validator-${var.environment}",
          "Payload" = {
            "workflow"                = "annual_nsrdb",
            "check_nrel_availability" = true,
            "time.$"                  = "$$.Execution.StartTime",
            "execution_mode"          = "standard"
          }
        },
        ResultSelector = {
          "run_id.$"       = "$.Payload.run_id",
          "run_date.$"     = "$.Payload.run_date",
          "date_key.$"     = "$.Payload.date_key",
          "target_year.$"  = "$.Payload.target_year",
          "is_available.$" = "$.Payload.is_available"
        },
        Next = "ChoiceAvailability"
      },
      ChoiceAvailability = {
        Type = "Choice",
        Choices = [
          {
            Variable      = "$.is_available",
            BooleanEquals = true,
            Next          = "IngestNSRDB"
          }
        ],
        Default = "NSRDBUnavailableAlert"
      },
      NSRDBUnavailableAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          "TopicArn"  = aws_sns_topic.alerts.arn,
          "Subject"   = "PROD Annual NSRDB: Data Not Yet Available from NREL",
          "Message.$" = "States.Format('Annual NSRDB data for target year {} is not yet published by NREL. No data written to data lake or Redshift. Durable pending year preserved; will retry on weekly schedule.', $.target_year)"
        },
        Next = "AnnualNoWriteCompleted"
      },
      AnnualNoWriteCompleted = {
        Type    = "Succeed",
        Comment = "Preserved durable state and exited without data mutation due to pending NREL availability"
      },
      IngestNSRDB = {
        Type     = "Task",
        Resource = "arn:aws:states:::lambda:invoke",
        Parameters = {
          "FunctionName" = "${var.project_name}-nsrdb-ingestion-${var.environment}",
          "Payload" = {
            "run_id.$"         = "$.run_id",
            "run_date.$"       = "$.run_date",
            "execution_mode"   = "standard",
            "update_watermark" = true
          }
        },
        ResultPath = "$.nsrdb_ingestion_result",
        Next       = "BronzeNSRDB",
        Retry = [{
          ErrorEquals     = ["States.ALL"],
          IntervalSeconds = 10,
          MaxAttempts     = 3,
          BackoffRate     = 2.0
        }],
        Catch = [{
          ErrorEquals = ["States.ALL"],
          ResultPath  = "$.nsrdb_error",
          Next        = "AnnualPipelineFailure"
        }]
      },
      BronzeNSRDB = {
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          "JobName" = "${var.project_name}-02_bronze_nsrdb-${var.environment}",
          "Arguments" = {
            "--environment"      = var.environment,
            "--run_date.$"       = "$.run_date",
            "--source"           = "nsrdb",
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id,
            "--run_id.$"         = "$.run_id",
            "--execution_mode"   = "standard"
          }
        },
        ResultPath = "$.bronze_result",
        Next       = "SilverStandardize",
        Catch = [{
          ErrorEquals = ["States.ALL"],
          ResultPath  = "$.nsrdb_error",
          Next        = "AnnualPipelineFailure"
        }]
      },
      SilverStandardize = {
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          "JobName" = "${var.project_name}-05_silver_standardize-${var.environment}",
          "Arguments" = {
            "--environment"      = var.environment,
            "--run_date.$"       = "$.run_date",
            "--source"           = "nsrdb",
            "--source_target"    = "nsrdb_only",
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id,
            "--run_id.$"         = "$.run_id",
            "--execution_mode"   = "standard"
          }
        },
        ResultPath = "$.silver_result",
        Next       = "GoldWeatherHourly",
        Catch = [{
          ErrorEquals = ["States.ALL"],
          ResultPath  = "$.nsrdb_error",
          Next        = "AnnualPipelineFailure"
        }]
      },
      GoldWeatherHourly = {
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          "JobName" = "${var.project_name}-09_gold_generation-${var.environment}",
          "Arguments" = {
            "--environment"       = var.environment,
            "--run_date.$"        = "$.run_date",
            "--source"            = "nsrdb",
            "--table_target"      = "fact_weather_hourly",
            "--data_lake_bucket"  = aws_s3_bucket.prod_bucket.id,
            "--run_id.$"          = "$.run_id",
            "--target_date_key.$" = "States.Format('{}', $.date_key)",
            "--execution_mode"    = "standard"
          }
        },
        ResultPath = "$.gold_result",
        # TODO(redshift): Restore `Next = "PublishRedshift"` and uncomment PublishRedshift when Redshift is active
        # Next       = "PublishRedshift",
        Next = "AnnualSuccessAlert",
        Catch = [{
          ErrorEquals = ["States.ALL"],
          ResultPath  = "$.nsrdb_error",
          Next        = "AnnualPipelineFailure"
        }]
      },
      # PublishRedshift = {
      #   Type     = "Task",
      #   Resource = "arn:aws:states:::glue:startJobRun.sync",
      #   Parameters = {
      #     "JobName" = "${var.project_name}-12_publish_redshift-${var.environment}",
      #     "Arguments" = {
      #       "--environment"        = var.environment,
      #       "--run_date.$"         = "$.run_date",
      #       "--data_lake_bucket"   = aws_s3_bucket.prod_bucket.id,
      #       "--run_id.$"           = "$.run_id",
      #       "--redshift_database"  = "solar_fleet_${var.environment}",
      #       "--redshift_workgroup" = "${var.project_name}-${var.environment}",
      #       "--execution_mode"     = "standard"
      #     }
      #   },
      #   Retry = [{
      #     ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
      #     IntervalSeconds = 15,
      #     MaxAttempts     = 2,
      #     BackoffRate     = 2.0
      #   }],
      #   ResultPath = "$.publish_result",
      #   Next       = "AnnualSuccessAlert",
      #   Catch = [{
      #     ErrorEquals = ["States.ALL"],
      #     ResultPath  = "$.nsrdb_error",
      #     Next        = "AnnualPipelineFailure"
      #   }]
      # },
      AnnualSuccessAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          "TopicArn" = aws_sns_topic.alerts.arn,
          # TODO(redshift): Restore Redshift wording when PublishRedshift is re-enabled
          # "Subject"   = "PROD Annual NSRDB Workflow Succeeded",
          # "Message.$" = "States.Format('Annual NSRDB ingestion and Redshift publish completed successfully for target year {}.', $.target_year)"
          "Subject"   = "PROD Annual NSRDB Workflow Succeeded (Redshift Bypassed)",
          "Message.$" = "States.Format('Annual NSRDB ingestion and lakehouse Gold weather processing completed successfully for target year {}. Redshift publish is currently disabled/bypassed.', $.target_year)"
        },
        End = true
      },
      AnnualPipelineFailure = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          "TopicArn"  = aws_sns_topic.alerts.arn,
          "Subject"   = "PROD Annual NSRDB Workflow FAILED",
          "Message.$" = "States.Format('Annual NSRDB workflow failed for year {}: {}', $.target_year, $.nsrdb_error)"
        },
        Next = "AnnualPipelineFailed"
      },
      AnnualPipelineFailed = {
        Type  = "Fail",
        Cause = "Annual NSRDB pipeline failed"
      }
    }
  })

  tags = {
    Name        = "${var.project_name}-nsrdb-annual-${var.environment}"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}
