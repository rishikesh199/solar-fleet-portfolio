locals {
  databases = ["solar_bronze", "solar_silver", "solar_gold", "solar_ops"]
  jobs = [
    "01_bronze_pvdaq", "02_bronze_nsrdb", "03_bronze_nasa_power", "04_bronze_eia",
    "05_silver_standardize", "06_silver_deduplicate", "07_silver_enrich",
    "08_gold_dimensions", "09_gold_generation", "10_gold_energy_loss", "11_gold_daily_metrics", "12_publish_redshift",
    "dq_runner"
  ]
}

resource "aws_glue_catalog_database" "dbs" {
  for_each = toset(local.databases)
  name     = "${each.key}_${lower(var.environment)}"
}

resource "aws_glue_security_configuration" "glue_sec_config" {
  name = "${var.project_name}-glue-sec-${var.environment}"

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

resource "aws_glue_job" "jobs" {
  for_each               = var.enable_glue_jobs ? toset(local.jobs) : toset([])
  name                   = "${var.project_name}-${each.key}-${var.environment}"
  role_arn               = var.glue_role_arn
  security_configuration = aws_glue_security_configuration.glue_sec_config.name
  glue_version           = "4.0"
  worker_type            = "G.1X"
  number_of_workers      = 2
  timeout                = 60
  max_retries            = 1

  execution_property {
    max_concurrent_runs = 5
  }

  command {
    script_location = "s3://${var.bucket_name}/scripts/glue/${each.key}.py"
    python_version  = "3"
  }
  default_arguments = {
    "--environment"      = var.environment
    "--run_date"         = "latest"
    "--source"           = each.key
    "--data_lake_bucket" = var.bucket_name
    "--extra-py-files"   = "s3://${var.bucket_name}/scripts/glue/glue_package.zip"
    "--datalake-formats" = "delta"
  }

  depends_on = [aws_glue_catalog_database.dbs]
}

resource "aws_glue_data_quality_ruleset" "main" {
  name    = "${replace(var.project_name, "-", "_")}_dq_ruleset_${var.environment}"
  ruleset = "Rules = [ RowCount > 0 ]"
}

