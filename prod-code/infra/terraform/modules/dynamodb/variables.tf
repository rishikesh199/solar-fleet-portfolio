variable "project_name" { type = string }
variable "environment" { type = string }
variable "kms_key_arn" {
  type        = string
  default     = null
  description = "Optional KMS CMK ARN for DynamoDB table encryption"
}
