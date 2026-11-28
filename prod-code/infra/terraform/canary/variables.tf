variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "project_name" {
  type    = string
  default = "solar-fleet"
}

variable "bucket_name" {
  type    = string
  default = "solar-fleet-data-prod-213d3bb7"
}

variable "kms_key_arn" {
  type    = string
  default = "arn:aws:kms:us-east-1:458563125213:key/386a0a26-e769-4663-985a-ddace33984d2"
}

variable "account_id" {
  type    = string
  default = "458563125213"
}
