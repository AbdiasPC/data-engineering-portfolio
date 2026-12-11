output "instance_id" {
  description = "The VM, for Systems Manager sessions (make vm-shell)."
  value       = aws_instance.vm.id
}

output "db_identifier" {
  value = aws_db_instance.store.identifier
}

output "db_endpoint" {
  description = "host:port of the store database (reachable from the VM only)."
  value       = aws_db_instance.store.endpoint
}

output "db_secret_arn" {
  description = "Secrets Manager secret holding the database user and password."
  value       = aws_db_instance.store.master_user_secret[0].secret_arn
}
