output "project_name" {
  description = "Name of the CodeBuild project"
  value       = aws_codebuild_project.glue4_validation.name
}

output "project_arn" {
  description = "ARN of the CodeBuild project"
  value       = aws_codebuild_project.glue4_validation.arn
}

output "role_arn" {
  description = "ARN of the CodeBuild execution role"
  value       = aws_iam_role.codebuild_role.arn
}
