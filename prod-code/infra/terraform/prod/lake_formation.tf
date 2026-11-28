resource "aws_lakeformation_resource" "prod_data_lake" {
  arn      = aws_s3_bucket.prod_bucket.arn
  role_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/aws-service-role/lakeformation.amazonaws.com/AWSServiceRoleForLakeFormationDataAccess"
}

resource "aws_lakeformation_permissions" "glue_db_permissions" {
  for_each    = toset(local.catalog_databases)
  principal   = aws_iam_role.glue_role.arn
  permissions = ["ALL"]

  database {
    name = "${each.value}_${var.environment}"
  }

  depends_on = [aws_glue_catalog_database.dbs]
}
