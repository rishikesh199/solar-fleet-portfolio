resource "aws_glue_security_configuration" "canary_glue_sec" {
  name = "${var.project_name}-glue-sec-canary"

  encryption_configuration {
    cloudwatch_encryption {
      cloudwatch_encryption_mode = "SSE-KMS"
      kms_key_arn                = var.kms_key_arn
    }
    job_bookmarks_encryption {
      job_bookmarks_encryption_mode = "CSE-KMS"
      kms_key_arn                   = var.kms_key_arn
    }
    s3_encryption {
      s3_encryption_mode = "SSE-KMS"
      kms_key_arn        = var.kms_key_arn
    }
  }
}

resource "aws_glue_job" "nsrdb_canary" {
  name                   = "${var.project_name}-02_bronze_nsrdb-canary"
  role_arn               = aws_iam_role.canary_glue_role.arn
  security_configuration = aws_glue_security_configuration.canary_glue_sec.name
  glue_version           = "4.0"
  worker_type            = "G.1X"
  number_of_workers      = 2
  timeout                = 15
  max_retries            = 0

  command {
    name            = "glueetl"
    script_location = "s3://${var.bucket_name}/${aws_s3_object.canary_glue_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--data_lake_bucket"                 = var.bucket_name
    "--environment"                      = "prod"
    "--execution_mode"                   = "canary"
    "--source"                           = "02_bronze_nsrdb"
    "--extra-py-files"                   = "s3://${var.bucket_name}/${aws_s3_object.canary_glue_package.key}"
    "--datalake-formats"                 = "delta"
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
  }

  tags = {
    Project     = "solar-fleet"
    Environment = "canary"
    CanaryScope = "isolated-nsrdb"
  }
}
