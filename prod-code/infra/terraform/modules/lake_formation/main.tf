data "aws_caller_identity" "current" {}

resource "aws_lakeformation_resource" "data_lake" {
  arn      = var.bucket_arn
  role_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/aws-service-role/lakeformation.amazonaws.com/AWSServiceRoleForLakeFormationDataAccess"
}

resource "aws_lakeformation_permissions" "admin_db" {
  for_each    = toset(var.database_names)
  principal   = var.admin_role_arn
  permissions = ["ALL"]

  database {
    name = each.value
  }
}


# Note: Table-level permissions are granted after Glue crawlers/jobs create the tables.
# Database-level ALL permissions are sufficient for initial deployment.

