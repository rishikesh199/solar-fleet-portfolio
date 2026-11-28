variable "project_name" {
  type        = string
  description = "Project name"
}

variable "environment" {
  type        = string
  description = "Deployment environment"
}

variable "lambda_role_arn" {
  type        = string
  description = "IAM execution role ARN for Lambdas"
}

variable "bucket_name" {
  type        = string
  description = "Data lake S3 bucket name"
}

variable "control_table_name" {
  type        = string
  default     = null
  description = "DynamoDB control table name"
}

variable "kms_key_arn" {
  type        = string
  default     = null
  description = "Optional KMS CMK ARN for Lambda environment variable encryption"
}

variable "alerts_topic_arn" {
  type        = string
  default     = null
  description = "Optional SNS topic ARN for failure alerts (ALERTS_TOPIC_ARN)"
}

variable "nrel_api_email" {
  type        = string
  default     = ""
  description = "Contact email registered for NREL NSRDB API access"
}
