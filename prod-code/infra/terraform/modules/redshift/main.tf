resource "random_password" "redshift_admin" {
  count            = var.create_redshift ? 1 : 0
  length           = 18
  special          = true
  override_special = "!#$%&*()-_=+[]{}<>:?"
}

resource "aws_redshiftserverless_namespace" "main" {
  count               = var.create_redshift ? 1 : 0
  namespace_name      = "${var.project_name}-${var.environment}"
  admin_username      = var.admin_username
  admin_user_password = var.admin_password != null ? var.admin_password : random_password.redshift_admin[0].result
  iam_roles           = [var.redshift_role_arn]
  kms_key_id          = var.kms_key_arn
}

resource "aws_redshiftserverless_workgroup" "main" {
  count               = var.create_redshift ? 1 : 0
  namespace_name      = aws_redshiftserverless_namespace.main[0].namespace_name
  workgroup_name      = "${var.project_name}-wg-${var.environment}"
  base_capacity       = 8
  publicly_accessible = false
}

