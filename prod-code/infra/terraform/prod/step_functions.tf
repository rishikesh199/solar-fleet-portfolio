resource "aws_sfn_state_machine" "pipeline" {
  name     = "${var.project_name}-pipeline-${var.environment}"
  role_arn = aws_iam_role.stepfunctions_role.arn

  definition = jsonencode({
    Comment = "Enterprise Solar Fleet Production Pipeline Orchestrator",
    StartAt = "ValidateConfig",
    States = {
      ValidateConfig = {
        Type     = "Task",
        Resource = "arn:aws:states:::lambda:invoke",
        Parameters = {
          "FunctionName" = "${var.project_name}-config-validator-${var.environment}",
          "Payload.$"    = "$"
        },
        ResultSelector = {
          "run_id.$"         = "$.Payload.run_id",
          "run_date.$"       = "$.Payload.run_date",
          "date_key.$"       = "$.Payload.date_key",
          "execution_mode.$" = "$.Payload.execution_mode",
          "is_canary.$"      = "$.Payload.is_canary",
          "target_site_id.$" = "$.Payload.target_site_id",
          "timezone.$"       = "$.Payload.timezone",
          "sources.$"        = "$.Payload.sources"
        },
        Retry = [
          {
            ErrorEquals     = ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
            IntervalSeconds = 5,
            MaxAttempts     = 3,
            BackoffRate     = 2.0
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "APIIngestion"
      },
      APIIngestion = {
        Type       = "Parallel",
        ResultPath = "$.ingestion_results",
        Next       = "BronzeProcessing",
        Catch = [{
          ErrorEquals = ["States.ALL"],
          ResultPath  = "$.error",
          Next        = "FailureAlert"
        }],
        Branches = [
          {
            StartAt = "IngestNASA",
            States = {
              IngestNASA = {
                Type     = "Task",
                Resource = "arn:aws:states:::lambda:invoke",
                Parameters = {
                  "FunctionName" = "${var.project_name}-nasa-power-ingestion-${var.environment}",
                  "Payload.$"    = "$"
                },
                End = true,
                Retry = [{
                  ErrorEquals     = ["States.ALL"],
                  IntervalSeconds = 5,
                  MaxAttempts     = 3,
                  BackoffRate     = 2.0
                }]
              }
            }
          },
          {
            StartAt = "IngestEIA",
            States = {
              IngestEIA = {
                Type     = "Task",
                Resource = "arn:aws:states:::lambda:invoke",
                Parameters = {
                  "FunctionName" = "${var.project_name}-eia-ingestion-${var.environment}",
                  "Payload.$"    = "$"
                },
                End = true,
                Retry = [{
                  ErrorEquals     = ["States.ALL"],
                  IntervalSeconds = 5,
                  MaxAttempts     = 3,
                  BackoffRate     = 2.0
                }]
              }
            }
          },
          {
            StartAt = "IngestPVDAQ",
            States = {
              IngestPVDAQ = {
                Type     = "Task",
                Resource = "arn:aws:states:::lambda:invoke",
                Parameters = {
                  "FunctionName" = "${var.project_name}-pvdaq-ingestion-${var.environment}",
                  "Payload.$"    = "$"
                },
                End = true,
                Retry = [{
                  ErrorEquals     = ["States.ALL"],
                  IntervalSeconds = 5,
                  MaxAttempts     = 3,
                  BackoffRate     = 2.0
                }]
              }
            }
          }
        ]
      },
      BronzeProcessing = {
        Type       = "Parallel",
        ResultPath = "$.bronze_results",
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "SilverStandardize",
        Branches = [
          {
            StartAt = "BronzePVDAQ",
            States = {
              BronzePVDAQ = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-01_bronze_pvdaq-${var.environment}",
                  Arguments = {
                    "--run_date.$"       = "$.run_date",
                    "--execution_mode.$" = "$.execution_mode",
                    "--environment"      = var.environment,
                    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
                  }
                },
                Retry = [
                  {
                    ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
                    IntervalSeconds = 15,
                    MaxAttempts     = 2,
                    BackoffRate     = 2.0
                  }
                ],
                End = true
              }
            }
          },
          {
            StartAt = "BronzeNASA",
            States = {
              BronzeNASA = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-03_bronze_nasa_power-${var.environment}",
                  Arguments = {
                    "--run_date.$"       = "$.run_date",
                    "--execution_mode.$" = "$.execution_mode",
                    "--environment"      = var.environment,
                    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
                  }
                },
                Retry = [
                  {
                    ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
                    IntervalSeconds = 15,
                    MaxAttempts     = 2,
                    BackoffRate     = 2.0
                  }
                ],
                End = true
              }
            }
          },
          {
            StartAt = "BronzeEIA",
            States = {
              BronzeEIA = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-04_bronze_eia-${var.environment}",
                  Arguments = {
                    "--run_date.$"       = "$.run_date",
                    "--execution_mode.$" = "$.execution_mode",
                    "--environment"      = var.environment,
                    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
                  }
                },
                Retry = [
                  {
                    ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
                    IntervalSeconds = 15,
                    MaxAttempts     = 2,
                    BackoffRate     = 2.0
                  }
                ],
                End = true
              }
            }
          }
        ]
      },
      SilverStandardize = {
        Type       = "Task",
        Resource   = "arn:aws:states:::glue:startJobRun.sync",
        ResultPath = "$.silver_standardize_result",
        Parameters = {
          JobName = "${var.project_name}-05_silver_standardize-${var.environment}",
          Arguments = {
            "--run_date.$"       = "$.run_date",
            "--execution_mode.$" = "$.execution_mode",
            "--environment"      = var.environment,
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
          }
        },
        Retry = [
          {
            ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
            IntervalSeconds = 15,
            MaxAttempts     = 2,
            BackoffRate     = 2.0
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "SilverDeduplicate"
      },
      SilverDeduplicate = {
        Type       = "Task",
        Resource   = "arn:aws:states:::glue:startJobRun.sync",
        ResultPath = "$.silver_deduplicate_result",
        Parameters = {
          JobName = "${var.project_name}-06_silver_deduplicate-${var.environment}",
          Arguments = {
            "--run_date.$"       = "$.run_date",
            "--execution_mode.$" = "$.execution_mode",
            "--environment"      = var.environment,
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
          }
        },
        Retry = [
          {
            ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
            IntervalSeconds = 15,
            MaxAttempts     = 2,
            BackoffRate     = 2.0
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "SilverEnrich"
      },
      SilverEnrich = {
        Type       = "Task",
        Resource   = "arn:aws:states:::glue:startJobRun.sync",
        ResultPath = "$.silver_enrich_result",
        Parameters = {
          JobName = "${var.project_name}-07_silver_enrich-${var.environment}",
          Arguments = {
            "--run_date.$"       = "$.run_date",
            "--execution_mode.$" = "$.execution_mode",
            "--environment"      = var.environment,
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
          }
        },
        Retry = [
          {
            ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
            IntervalSeconds = 15,
            MaxAttempts     = 2,
            BackoffRate     = 2.0
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "RunMultiSourceDataQuality"
      },
      RunMultiSourceDataQuality = {
        Type       = "Parallel",
        ResultPath = "$.multi_source_dq_result",
        Branches = [
          {
            StartAt = "DQSilverNSRDB",
            States = {
              DQSilverNSRDB = {
                Type       = "Task",
                Resource   = "arn:aws:states:::glue:startJobRun.sync",
                ResultPath = "$.dq_nsrdb_result",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"           = "nsrdb",
                    "--layer"            = "silver",
                    "--table_name"       = "nsrdb_hourly",
                    "--run_date.$"       = "$.run_date",
                    "--execution_mode.$" = "$.execution_mode",
                    "--environment"      = var.environment,
                    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
                  }
                },
                Next = "DQSilverNASAPower"
              },
              DQSilverNASAPower = {
                Type       = "Task",
                Resource   = "arn:aws:states:::glue:startJobRun.sync",
                ResultPath = "$.dq_nasa_power_result",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"           = "nasa_power",
                    "--layer"            = "silver",
                    "--table_name"       = "nasa_power_hourly",
                    "--run_date.$"       = "$.run_date",
                    "--execution_mode.$" = "$.execution_mode",
                    "--environment"      = var.environment,
                    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
                  }
                },
                Next = "DQSilverEIAGeneration"
              },
              DQSilverEIAGeneration = {
                Type       = "Task",
                Resource   = "arn:aws:states:::glue:startJobRun.sync",
                ResultPath = "$.dq_eia_generation_result",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"           = "eia",
                    "--layer"            = "silver",
                    "--table_name"       = "eia_generation",
                    "--run_date.$"       = "$.run_date",
                    "--execution_mode.$" = "$.execution_mode",
                    "--environment"      = var.environment,
                    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
                  }
                },
                Next = "DQSilverEIARetail"
              },
              DQSilverEIARetail = {
                Type       = "Task",
                Resource   = "arn:aws:states:::glue:startJobRun.sync",
                ResultPath = "$.dq_eia_retail_result",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"           = "eia_retail",
                    "--layer"            = "silver",
                    "--table_name"       = "eia_retail_rates",
                    "--run_date.$"       = "$.run_date",
                    "--execution_mode.$" = "$.execution_mode",
                    "--environment"      = var.environment,
                    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
                  }
                },
                End = true
              }
            }
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "ClassifyDQFailure"
          }
        ],
        Next = "RunDataQuality"
      },
      RunDataQuality = {
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          JobName = "${var.project_name}-dq_runner-${var.environment}",
          Arguments = {
            "--source"           = "pvdaq",
            "--layer"            = "silver",
            "--table_name"       = "pv_measurements",
            "--run_date.$"       = "$.run_date",
            "--execution_mode.$" = "$.execution_mode",
            "--environment"      = var.environment,
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
          }
        },
        ResultPath = "$.dq_result",
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "ClassifyDQFailure"
          }
        ],
        Next = "GoldDimensions"
      },
      ClassifyDQFailure = {
        Type = "Choice",
        Choices = [
          {
            Variable  = "$.error.Cause",
            IsPresent = false,
            Next      = "DQTechnicalFailureAlert"
          },
          {
            Variable = "$.error.Cause",
            IsString = false,
            Next     = "DQTechnicalFailureAlert"
          },
          {
            Variable      = "$.error.Cause",
            StringMatches = "*DataQualityCriticalFailureError*",
            Next          = "QuarantineAlert"
          },
          {
            Variable      = "$.error.Cause",
            StringMatches = "*Data Quality Gate Failed*",
            Next          = "QuarantineAlert"
          }
        ],
        Default = "DQTechnicalFailureAlert"
      },
      QuarantineAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn,
          Subject     = "PROD Solar Fleet DQ Threshold FAILED (Records Quarantined)",
          "Message.$" = "States.Format('Data Quality Threshold Alert for run_date {} (execution_mode: {}): Critical DQ rule violations detected and quarantined before Gold layer. Error: {}', $.run_date, $.execution_mode, $.error)"
        },
        Next = "PipelineFailure"
      },
      DQTechnicalFailureAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn,
          Subject     = "PROD Solar Fleet Pipeline FAILED (DQ Stage Technical Error)",
          "Message.$" = "States.Format('Solar Fleet pipeline failed due to a technical/runtime error during the Silver Data Quality stage for run_date {} (execution_mode: {}). No DQ rule threshold violation or record quarantine was reported by this error. Error: {}', $.run_date, $.execution_mode, $.error)"
        },
        Next = "PipelineFailure"
      },
      GoldDimensions = {
        Type       = "Task",
        Resource   = "arn:aws:states:::glue:startJobRun.sync",
        ResultPath = "$.gold_dimensions_result",
        Parameters = {
          JobName = "${var.project_name}-08_gold_dimensions-${var.environment}",
          Arguments = {
            "--run_date.$"       = "$.run_date",
            "--execution_mode.$" = "$.execution_mode",
            "--environment"      = var.environment,
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
          }
        },
        Retry = [
          {
            ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
            IntervalSeconds = 15,
            MaxAttempts     = 2,
            BackoffRate     = 2.0
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "GoldGeneration"
      },
      GoldGeneration = {
        Type       = "Task",
        Resource   = "arn:aws:states:::glue:startJobRun.sync",
        ResultPath = "$.gold_generation_result",
        Parameters = {
          JobName = "${var.project_name}-09_gold_generation-${var.environment}",
          Arguments = {
            "--run_date.$"       = "$.run_date",
            "--execution_mode.$" = "$.execution_mode",
            "--environment"      = var.environment,
            "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
          }
        },
        Retry = [
          {
            ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
            IntervalSeconds = 15,
            MaxAttempts     = 2,
            BackoffRate     = 2.0
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "GoldDependentFacts"
      },
      GoldDependentFacts = {
        Type       = "Parallel",
        ResultPath = "$.gold_facts_results",
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "RedshiftLoad",
        Branches = [
          {
            StartAt = "GoldEnergyLoss",
            States = {
              GoldEnergyLoss = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-10_gold_energy_loss-${var.environment}",
                  Arguments = {
                    "--run_date.$"        = "$.run_date",
                    "--target_date_key.$" = "States.Format('{}', $.date_key)",
                    "--execution_mode.$"  = "$.execution_mode",
                    "--environment"       = var.environment,
                    "--data_lake_bucket"  = aws_s3_bucket.prod_bucket.id
                  }
                },
                Retry = [
                  {
                    ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
                    IntervalSeconds = 15,
                    MaxAttempts     = 2,
                    BackoffRate     = 2.0
                  }
                ],
                End = true
              }
            }
          },
          {
            StartAt = "GoldDailyMetrics",
            States = {
              GoldDailyMetrics = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-11_gold_daily_metrics-${var.environment}",
                  Arguments = {
                    "--run_date.$"        = "$.run_date",
                    "--target_date_key.$" = "States.Format('{}', $.date_key)",
                    "--execution_mode.$"  = "$.execution_mode",
                    "--environment"       = var.environment,
                    "--data_lake_bucket"  = aws_s3_bucket.prod_bucket.id
                  }
                },
                Retry = [
                  {
                    ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
                    IntervalSeconds = 15,
                    MaxAttempts     = 2,
                    BackoffRate     = 2.0
                  }
                ],
                End = true
              }
            }
          }
        ]
      },
      RedshiftLoad = {
        Type       = "Task",
        Resource   = "arn:aws:states:::glue:startJobRun.sync",
        ResultPath = "$.redshift_load_result",
        Parameters = {
          JobName = "${var.project_name}-12_publish_redshift-${var.environment}",
          Arguments = {
            "--run_date.$"         = "$.run_date",
            "--execution_mode.$"   = "$.execution_mode",
            "--redshift_database"  = "solar_fleet_${var.environment}",
            "--redshift_workgroup" = "${var.project_name}-${var.environment}",
            "--environment"        = var.environment,
            "--data_lake_bucket"   = aws_s3_bucket.prod_bucket.id
          }
        },
        Retry = [
          {
            ErrorEquals     = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"],
            IntervalSeconds = 15,
            MaxAttempts     = 2,
            BackoffRate     = 2.0
          }
        ],
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "FailureAlert"
          }
        ],
        Next = "PostValidation"
      },
      PostValidation = {
        Type = "Choice",
        Choices = [
          {
            And = [
              {
                Variable  = "$.redshift_load_result.JobRunState",
                IsPresent = true
              },
              {
                Variable     = "$.redshift_load_result.JobRunState",
                StringEquals = "SUCCEEDED"
              }
            ],
            Next = "NotifySuccess"
          }
        ],
        Default = "FailureAlert"
      },
      NotifySuccess = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn,
          Subject     = "PROD Solar Fleet Pipeline + Redshift Validation SUCCEEDED",
          "Message.$" = "States.Format('Solar Fleet pipeline, Redshift staging load, and serving validation succeeded for run_date {} (execution_mode: {}).', $.run_date, $.execution_mode)"
        },
        Next = "PublishSuccess"
      },
      PublishSuccess = {
        Type = "Succeed"
      },
      FailureAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn,
          Subject     = "PROD Solar Fleet Pipeline FAILED",
          "Message.$" = "States.Format('Solar Fleet pipeline failed for run_date {} (execution_mode: {}). Redshift publish halted cleanly without false success. Error: {}', $.run_date, $.execution_mode, $.error)"
        },
        Next = "PipelineFailure"
      },
      PipelineFailure = {
        Type = "Fail"
      }
    }
  })

  tags = {
    Name        = "${var.project_name}-pipeline-${var.environment}"
    Environment = var.environment
  }
}
