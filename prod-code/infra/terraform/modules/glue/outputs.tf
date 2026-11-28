output "database_names" {
  value = [for db in aws_glue_catalog_database.dbs : db.name]
}
output "glue_job_names" {
  value = [for j in aws_glue_job.jobs : j.name]
}
