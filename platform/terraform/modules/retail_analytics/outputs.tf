output "workgroup" {
  description = "Athena workgroup to run queries in."
  value       = aws_athena_workgroup.this.name
}

output "results_url" {
  description = "Where Athena writes query results."
  value       = "s3://${aws_s3_bucket.results.bucket}/results/"
}
