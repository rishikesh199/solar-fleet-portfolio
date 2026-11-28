resource "aws_s3_object" "canary_glue_script" {
  bucket     = var.bucket_name
  key        = "scripts/glue/canary/02_bronze_nsrdb_canary.py"
  source     = "${path.module}/../../../glue/bronze/02_bronze_nsrdb.py"
  kms_key_id = var.kms_key_arn

  tags = {
    Project     = "solar-fleet"
    Environment = "canary"
    CanaryScope = "isolated-nsrdb"
  }
}

resource "aws_s3_object" "canary_glue_package" {
  bucket     = var.bucket_name
  key        = "scripts/glue/canary/glue_package_canary.zip"
  source     = "${path.module}/../../../dist/glue_package_canary.zip"
  kms_key_id = var.kms_key_arn

  tags = {
    Project     = "solar-fleet"
    Environment = "canary"
    CanaryScope = "isolated-nsrdb"
  }
}

