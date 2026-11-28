output "bucket_name" {
  description = "Production data lake S3 bucket name"
  value       = aws_s3_bucket.prod_bucket.id
}

output "bucket_arn" {
  description = "Production data lake S3 bucket ARN"
  value       = aws_s3_bucket.prod_bucket.arn
}

output "kms_key_arn" {
  description = "Production KMS key ARN"
  value       = aws_kms_key.prod_key.arn
}

output "kms_key_alias" {
  description = "Production KMS key alias"
  value       = aws_kms_alias.prod_alias.name
}

output "glue_execution_role_arn" {
  description = "Production Glue execution role ARN"
  value       = aws_iam_role.glue_role.arn
}

output "lambda_execution_role_arn" {
  description = "Production Lambda execution role ARN"
  value       = aws_iam_role.lambda_role.arn
}

output "stepfunctions_role_arn" {
  description = "Production Step Functions role ARN"
  value       = aws_iam_role.stepfunctions_role.arn
}

output "codebuild_role_arn" {
  description = "Production CodeBuild role ARN"
  value       = aws_iam_role.codebuild_role.arn
}

output "operator_role_arn" {
  description = "Production Operator role ARN"
  value       = aws_iam_role.operator_role.arn
}

output "readonly_role_arn" {
  description = "Production Read-Only role ARN"
  value       = aws_iam_role.readonly_role.arn
}

output "ingestion_control_table_name" {
  description = "Production Ingestion Control DynamoDB table name"
  value       = aws_dynamodb_table.ingestion_control.name
}

output "audit_log_table_name" {
  description = "Production Audit Log DynamoDB table name"
  value       = aws_dynamodb_table.audit_log.name
}

output "pipeline_state_machine_arn" {
  description = "Production Step Functions State Machine ARN"
  value       = aws_sfn_state_machine.pipeline.arn
}

output "glue_databases" {
  description = "Production Glue Catalog databases"
  value       = [for db in aws_glue_catalog_database.dbs : db.name]
}

output "sns_alerts_topic_arn" {
  description = "Production SNS Alerts topic ARN"
  value       = aws_sns_topic.alerts.arn
}

output "redshift_role_arn" {
  description = "Production Redshift S3 access role ARN"
  value       = aws_iam_role.redshift_role.arn
}
