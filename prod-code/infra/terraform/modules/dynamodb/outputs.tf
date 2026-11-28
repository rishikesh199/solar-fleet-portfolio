output "ingestion_control_table_name" {
  value = aws_dynamodb_table.ingestion_control.name
}
output "audit_log_table_name" {
  value = aws_dynamodb_table.audit_log.name
}
