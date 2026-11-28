variable "aws_region" {
  type        = string
  description = "AWS region for deployment"
  default     = "us-east-1"
}

variable "environment" {
  type        = string
  description = "Environment name"
  default     = "prod"
}

variable "project_name" {
  type        = string
  description = "Name of the project"
  default     = "solar-fleet"
}

variable "alert_email" {
  type        = string
  description = "Email address for alerts"
  default     = "solar-fleet-prod-ops@placeholder.internal"
}

variable "trusted_operator_principal_arns" {
  type        = list(string)
  description = "Explicit IAM role/user/SSO principal ARNs allowed to assume solar-fleet-prod-operator-role (no wildcards)"
  default     = []

  validation {
    condition = alltrue([
      for arn in var.trusted_operator_principal_arns :
      can(regex("^arn:aws[a-z-]*:iam::\\d{12}:(user|role)/[A-Za-z0-9_+=,.@/-]+$", arn)) && !can(regex("\\*", arn))
    ])
    error_message = "trusted_operator_principal_arns entries must be concrete IAM user/role ARNs without wildcards."
  }
}

variable "trusted_readonly_principal_arns" {
  type        = list(string)
  description = "Explicit IAM role/user/SSO principal ARNs allowed to assume solar-fleet-prod-readonly-role (no wildcards)"
  default     = []

  validation {
    condition = alltrue([
      for arn in var.trusted_readonly_principal_arns :
      can(regex("^arn:aws[a-z-]*:iam::\\d{12}:(user|role)/[A-Za-z0-9_+=,.@/-]+$", arn)) && !can(regex("\\*", arn))
    ])
    error_message = "trusted_readonly_principal_arns entries must be concrete IAM user/role ARNs without wildcards."
  }
}

variable "nrel_api_email" {
  type        = string
  description = "Operational team mailbox for NREL NSRDB API registration (supplied at cutover/runtime, never hardcoded PII)"
  default     = ""
}
