variable "project_name" { type = string }
variable "environment" { type = string }
variable "lambda_function_names" { type = map(string) }
variable "glue_job_names" { type = list(string) }
variable "sfn_arn" { type = string }
variable "sns_alerts_arn" { type = string }
variable "kms_key_arn" {
  type        = string
  default     = null
  description = "Optional KMS CMK ARN for CloudWatch log group encryption"
}
