variable "database_name" {
  description = "Glue Data Catalog database shared by every project's monitoring tables."
  type        = string
  default     = "data_ops"
}

variable "catalog_account_id" {
  description = "Account that owns the Glue catalog. Leave null on AWS (your account); set it where the provider can't look the account up, such as Floci."
  type        = string
  default     = null
}

variable "tag_catalog" {
  description = "Tag the database. Off on Floci, which accepts Glue tags but doesn't keep them."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Extra tags."
  type        = map(string)
  default     = {}
}
