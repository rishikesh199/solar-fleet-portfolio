module "kms" {
  source       = "./modules/kms"
  project_name = var.project_name
  environment  = var.environment
}

module "s3" {
  source       = "./modules/s3"
  project_name = var.project_name
  environment  = var.environment
  kms_key_arn  = module.kms.kms_key_arn
}

module "iam" {
  source        = "./modules/iam"
  project_name  = var.project_name
  environment   = var.environment
  s3_bucket_arn = module.s3.bucket_arn
  kms_key_arn   = module.kms.kms_key_arn
}

module "secrets_manager" {
  source       = "./modules/secrets_manager"
  project_name = var.project_name
  environment  = var.environment
  kms_key_arn  = module.kms.kms_key_arn
}

module "dynamodb" {
  source       = "./modules/dynamodb"
  project_name = var.project_name
  environment  = var.environment
  kms_key_arn  = module.kms.kms_key_arn
}

module "glue" {
  source           = "./modules/glue"
  project_name     = var.project_name
  environment      = var.environment
  glue_role_arn    = module.iam.glue_execution_role_arn
  bucket_name      = module.s3.bucket_name
  kms_key_arn      = module.kms.kms_key_arn
  enable_glue_jobs = var.enable_glue_jobs
  depends_on       = [module.iam, module.s3, module.kms]
}

module "lambda" {
  source             = "./modules/lambda"
  project_name       = var.project_name
  environment        = var.environment
  lambda_role_arn    = module.iam.lambda_execution_role_arn
  bucket_name        = module.s3.bucket_name
  control_table_name = module.dynamodb.ingestion_control_table_name
  kms_key_arn        = module.kms.kms_key_arn
  alerts_topic_arn   = module.sns.alerts_topic_arn
  depends_on         = [module.iam, module.s3, module.kms, module.dynamodb, module.sns]
}

module "sns" {
  source       = "./modules/sns"
  project_name = var.project_name
  environment  = var.environment
  kms_key_arn  = module.kms.kms_key_arn
  alert_email  = var.alert_email
}

module "step_functions" {
  source         = "./modules/step_functions"
  project_name   = var.project_name
  environment    = var.environment
  sfn_role_arn   = module.iam.stepfunctions_role_arn
  lambda_arns    = module.lambda.lambda_function_arns
  glue_job_names = module.glue.glue_job_names
  sns_topic_arn  = module.sns.alerts_topic_arn
}

module "eventbridge" {
  source                  = "./modules/eventbridge"
  project_name            = var.project_name
  environment             = var.environment
  step_functions_sfn_arn  = module.step_functions.state_machine_arn
  step_functions_role_arn = module.iam.stepfunctions_role_arn
}

module "cloudwatch" {
  source                = "./modules/cloudwatch"
  project_name          = var.project_name
  environment           = var.environment
  lambda_function_names = module.lambda.lambda_function_names
  glue_job_names        = module.glue.glue_job_names
  sfn_arn               = module.step_functions.state_machine_arn
  sns_alerts_arn        = module.sns.alerts_topic_arn
  kms_key_arn           = module.kms.kms_key_arn
}

module "lake_formation" {
  source         = "./modules/lake_formation"
  project_name   = var.project_name
  environment    = var.environment
  bucket_arn     = module.s3.bucket_arn
  admin_role_arn = module.iam.lakeformation_admin_role_arn
  database_names = module.glue.database_names
}

module "redshift" {
  source            = "./modules/redshift"
  project_name      = var.project_name
  environment       = var.environment
  redshift_role_arn = module.iam.redshift_role_arn
  kms_key_arn       = module.kms.kms_key_arn
}

module "codebuild" {
  source         = "./modules/codebuild"
  project_name   = var.project_name
  environment    = var.environment
  s3_bucket_arn  = module.s3.bucket_arn
  s3_bucket_name = module.s3.bucket_name
  kms_key_arn    = module.kms.kms_key_arn
  depends_on     = [module.iam, module.s3, module.kms]
}

