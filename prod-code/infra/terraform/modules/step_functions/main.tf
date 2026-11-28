resource "aws_sfn_state_machine" "pipeline" {
  name     = "${var.project_name}-pipeline-${var.environment}"
  role_arn = var.sfn_role_arn

  definition = jsonencode({
    Comment = "Enterprise Solar Fleet Data Pipeline Orchestrator",
    StartAt = "ValidateConfig",
    States = {
      ValidateConfig = {
        Type = "Pass",
        Next = "APIIngestion"
      },
      APIIngestion = {
        Type = "Parallel",
        Next = "BronzeProcessing",
        Catch = [{
          ErrorEquals = ["States.ALL"],
          ResultPath  = "$.error",
          Next        = "FailureAlert"
        }],
        Branches = [
          {
            StartAt = "IngestNSRDB",
            States = {
              IngestNSRDB = {
                Type     = "Task",
                Resource = "arn:aws:states:::lambda:invoke",
                Parameters = {
                  "FunctionName" = "${var.project_name}-nsrdb-ingestion-${var.environment}",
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
        Type = "Parallel",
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
                  JobName = "${var.project_name}-01_bronze_pvdaq-${var.environment}"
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
            StartAt = "BronzeNSRDB",
            States = {
              BronzeNSRDB = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-02_bronze_nsrdb-${var.environment}"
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
                  JobName = "${var.project_name}-03_bronze_nasa_power-${var.environment}"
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
                  JobName = "${var.project_name}-04_bronze_eia-${var.environment}"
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
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          JobName = "${var.project_name}-05_silver_standardize-${var.environment}"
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
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          JobName = "${var.project_name}-06_silver_deduplicate-${var.environment}"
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
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          JobName = "${var.project_name}-07_silver_enrich-${var.environment}"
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
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"     = "nsrdb",
                    "--layer"      = "silver",
                    "--table_name" = "nsrdb_hourly"
                  }
                },
                End = true
              }
            }
          },
          {
            StartAt = "DQSilverNASAPower",
            States = {
              DQSilverNASAPower = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"     = "nasa_power",
                    "--layer"      = "silver",
                    "--table_name" = "nasa_power_hourly"
                  }
                },
                End = true
              }
            }
          },
          {
            StartAt = "DQSilverEIAGeneration",
            States = {
              DQSilverEIAGeneration = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"     = "eia",
                    "--layer"      = "silver",
                    "--table_name" = "eia_generation"
                  }
                },
                End = true
              }
            }
          },
          {
            StartAt = "DQSilverEIARetail",
            States = {
              DQSilverEIARetail = {
                Type     = "Task",
                Resource = "arn:aws:states:::glue:startJobRun.sync",
                Parameters = {
                  JobName = "${var.project_name}-dq_runner-${var.environment}",
                  Arguments = {
                    "--source"     = "eia_retail",
                    "--layer"      = "silver",
                    "--table_name" = "eia_retail_rates"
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
            Next        = "QuarantineAlert"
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
            "--source"     = "pvdaq",
            "--layer"      = "silver",
            "--table_name" = "pv_measurements"
          }
        },
        ResultPath = "$.dq_result",
        Catch = [
          {
            ErrorEquals = ["States.ALL"],
            ResultPath  = "$.error",
            Next        = "QuarantineAlert"
          }
        ],
        Next = "GoldDimensions"
      },
      QuarantineAlert = {
        Type     = "Task",
        Resource = "arn:aws:states:::sns:publish",
        Parameters = {
          TopicArn = var.sns_topic_arn,
          Message  = "Data Quality Threshold Alert: Critical defects detected. Records quarantined."
        },
        Next = "PipelineFailure"
      },
      GoldDimensions = {
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          JobName = "${var.project_name}-08_gold_dimensions-${var.environment}"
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
        Type     = "Task",
        Resource = "arn:aws:states:::glue:startJobRun.sync",
        Parameters = {
          JobName = "${var.project_name}-09_gold_generation-${var.environment}"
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
        Type = "Parallel",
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
                  JobName = "${var.project_name}-10_gold_energy_loss-${var.environment}"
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
                  JobName = "${var.project_name}-11_gold_daily_metrics-${var.environment}"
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
            "--redshift_database"  = "solar_fleet_${var.environment}",
            "--redshift_workgroup" = "${var.project_name}-${var.environment}",
            "--environment"        = var.environment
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
          TopicArn = var.sns_topic_arn,
          Message  = "Solar Fleet pipeline, Redshift staging load, and serving validation succeeded."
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
          TopicArn = var.sns_topic_arn,
          Message  = "Solar Fleet pipeline failed during ETL or Redshift validation. See Step Functions execution history."
        },
        Next = "PipelineFailure"
      },
      PipelineFailure = {
        Type = "Fail"
      }
    }
  })
}
