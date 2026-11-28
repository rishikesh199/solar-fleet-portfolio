variable "project_name" { type = string }
variable "environment" { type = string }
variable "glue_role_arn" { type = string }
variable "bucket_name" { type = string }
variable "kms_key_arn" { type = string }
variable "enable_glue_jobs" {
  type        = bool
  description = "Whether to provision AWS Glue jobs"
  default     = true
}
