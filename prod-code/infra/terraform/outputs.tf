output "data_lake_bucket_name" {
  value = module.s3.bucket_name
}

output "redshift_serverless_endpoint" {
  value = module.redshift.workgroup_endpoint
}

output "step_functions_state_machine_arn" {
  value = module.step_functions.state_machine_arn
}

output "dynamodb_ingestion_control_table" {
  value = module.dynamodb.ingestion_control_table_name
}

output "codebuild_project_name" {
  value = module.codebuild.project_name
}

output "codebuild_project_arn" {
  value = module.codebuild.project_arn
}

