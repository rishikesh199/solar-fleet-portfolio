variable "project_name" {
  type        = string
  description = "Project name"
}

variable "environment" {
  type        = string
  description = "Deployment environment"
}

variable "redshift_role_arn" {
  type        = string
  description = "IAM role ARN for Redshift Serverless S3 access"
}

variable "admin_username" {
  type        = string
  default     = "admin"
  description = "Admin master username for Redshift Serverless"
}

variable "admin_password" {
  type        = string
  default     = null
  sensitive   = true
  description = "Admin password for Redshift Serverless. If null, a secure random password is generated."
}

variable "create_redshift" {
  type        = bool
  default     = false
  description = "Set to true once Redshift Serverless subscription is enabled in this AWS account."
}

variable "kms_key_arn" {
  type        = string
  default     = null
  description = "Optional KMS CMK ARN for Redshift Serverless namespace encryption"
}

