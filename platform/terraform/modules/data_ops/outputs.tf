output "database" {
  description = "Where every project registers its monitoring tables (--ops-database)."
  value       = aws_glue_catalog_database.ops.name
}
