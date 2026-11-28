variable "project_name" {
  description = "Project name identifier"
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
}

variable "s3_bucket_arn" {
  description = "ARN of the primary data lake S3 bucket"
  type        = string
}

variable "s3_bucket_name" {
  description = "Name of the primary data lake S3 bucket"
  type        = string
}

variable "kms_key_arn" {
  description = "ARN of the customer-managed KMS key for encryption"
  type        = string
}
