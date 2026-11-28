output "lambda_function_arns" {
  value = { for k, v in aws_lambda_function.ingestion : k => v.arn }
}
output "lambda_function_names" {
  value = { for k, v in aws_lambda_function.ingestion : k => v.function_name }
}
