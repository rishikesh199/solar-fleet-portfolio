output "namespace_name" {
  value = try(aws_redshiftserverless_namespace.main[0].namespace_name, null)
}

output "workgroup_endpoint" {
  value = try(aws_redshiftserverless_workgroup.main[0].endpoint, null)
}

