output "lake_url" {
  description = "Lake location for the pipeline (--lake and LAKE_PATH)."
  value       = "s3://${aws_s3_bucket.lake.bucket}"
}

output "state_url" {
  description = "Watermark state location for the extraction (--state)."
  value       = "dynamodb://${aws_dynamodb_table.state.name}"
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "state_table" {
  value = aws_dynamodb_table.state.name
}

output "catalog_database" {
  value = aws_glue_catalog_database.lake.name
}
