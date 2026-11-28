locals {
  catalog_databases = [
    "solar_fleet",
    "solar_bronze",
    "solar_silver",
    "solar_gold",
    "solar_ops"
  ]

  jobs = [
    "01_bronze_pvdaq",
    "02_bronze_nsrdb",
    "03_bronze_nasa_power",
    "04_bronze_eia",
    "05_silver_standardize",
    "06_silver_deduplicate",
    "07_silver_enrich",
    "08_gold_dimensions",
    "09_gold_generation",
    "10_gold_energy_loss",
    "11_gold_daily_metrics",
    "12_publish_redshift",
    "dq_runner"
  ]
}

resource "aws_glue_catalog_database" "dbs" {
  for_each = toset(local.catalog_databases)
  name     = "${each.key}_${lower(var.environment)}"

  description = "Production Glue Catalog Database for ${each.key}"
}

resource "aws_glue_security_configuration" "prod_sec_config" {
  name = "${var.project_name}-glue-sec-config-${var.environment}"

  encryption_configuration {
    cloudwatch_encryption {
      cloudwatch_encryption_mode = "SSE-KMS"
      kms_key_arn                = aws_kms_key.prod_key.arn
    }
    job_bookmarks_encryption {
      job_bookmarks_encryption_mode = "CSE-KMS"
      kms_key_arn                   = aws_kms_key.prod_key.arn
    }
    s3_encryption {
      s3_encryption_mode = "SSE-KMS"
      kms_key_arn        = aws_kms_key.prod_key.arn
    }
  }
}

resource "aws_glue_job" "jobs" {
  for_each               = toset(local.jobs)
  name                   = "${var.project_name}-${each.key}-${var.environment}"
  role_arn               = aws_iam_role.glue_role.arn
  glue_version           = "4.0"
  worker_type            = "G.1X"
  number_of_workers      = 2
  timeout                = 60
  max_retries            = 1
  security_configuration = aws_glue_security_configuration.prod_sec_config.name

  execution_property {
    max_concurrent_runs = 5
  }

  command {
    script_location = "s3://${aws_s3_bucket.prod_bucket.id}/scripts/glue/${each.key}.py"
    python_version  = "3"
  }

  default_arguments = {
    "--environment"      = var.environment
    "--run_date"         = "latest"
    "--source"           = each.key
    "--data_lake_bucket" = aws_s3_bucket.prod_bucket.id
    "--extra-py-files"   = "s3://${aws_s3_bucket.prod_bucket.id}/scripts/glue/glue_package.zip"
    "--datalake-formats" = "delta"
    "--conf"             = "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
  }

  tags = {
    Name        = "${var.project_name}-${each.key}-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_glue_data_quality_ruleset" "main" {
  name    = "${replace(var.project_name, "-", "_")}_dq_ruleset_${var.environment}"
  ruleset = "Rules = [ RowCount > 0 ]"
}
