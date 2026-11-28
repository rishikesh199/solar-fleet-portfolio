variable "project_name" { type = string }
variable "environment" { type = string }
variable "sfn_role_arn" { type = string }
variable "lambda_arns" { type = map(string) }
variable "glue_job_names" { type = list(string) }
variable "sns_topic_arn" { type = string }
