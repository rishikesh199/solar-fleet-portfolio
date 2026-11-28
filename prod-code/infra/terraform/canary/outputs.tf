output "canary_lambda_name" {
  value = aws_lambda_function.nsrdb_canary.function_name
}

output "canary_lambda_arn" {
  value = aws_lambda_function.nsrdb_canary.arn
}

output "canary_glue_job_name" {
  value = aws_glue_job.nsrdb_canary.name
}

output "canary_glue_role_arn" {
  value = aws_iam_role.canary_glue_role.arn
}

output "canary_lambda_role_arn" {
  value = aws_iam_role.canary_lambda_role.arn
}

output "canary_glue_script_s3_key" {
  value = aws_s3_object.canary_glue_script.key
}
