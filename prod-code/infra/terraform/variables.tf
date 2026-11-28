variable "aws_region" {
  type        = string
  description = "AWS region for deployment"
  default     = "us-east-1"
}

variable "environment" {
  type        = string
  description = "Environment name (e.g., dev, test, prod)"
  default     = "dev"
}

variable "project_name" {
  type        = string
  description = "Name of the project"
  default     = "solar-fleet"
}

variable "alert_email" {
  type        = string
  description = "Email address for alerts"
  default     = "alerts@solar-fleet.internal"
}

variable "tags" {
  type        = map(string)
  description = "Additional tags"
  default     = {}
}

variable "enable_glue_jobs" {
  type        = bool
  description = "Whether to provision AWS Glue jobs (can be set to false if account has an AWS Glue service restriction)"
  default     = true
}
