output "glue_execution_role_arn" { value = aws_iam_role.glue_execution_role.arn }
output "lambda_execution_role_arn" { value = aws_iam_role.lambda_execution_role.arn }
output "stepfunctions_role_arn" { value = aws_iam_role.stepfunctions_role.arn }
output "redshift_role_arn" { value = aws_iam_role.redshift_role.arn }
output "lakeformation_admin_role_arn" { value = aws_iam_role.lakeformation_admin.arn }
