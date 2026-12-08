variable "environment" {
  description = "Where this runs: local (Floci) or aws. Used in names and tags."
  type        = string

  validation {
    condition     = contains(["local", "aws"], var.environment)
    error_message = "environment must be local or aws."
  }
}

variable "lake_bucket_name" {
  description = "S3 bucket for the data lake (raw, bronze, silver and gold). Bucket names are global on AWS, so the aws environment should add a unique suffix."
  type        = string
}

variable "state_table_name" {
  description = "DynamoDB table holding the extraction watermarks and run locks."
  type        = string
  default     = "etl_control"
}

variable "catalog_database_name" {
  description = "Glue Data Catalog database where Athena will find the lake's tables."
  type        = string
  default     = "retail_lake"
}

variable "catalog_account_id" {
  description = "Account that owns the Glue catalog. Leave null on AWS (your account); set it where the provider can't look the account up, such as Floci."
  type        = string
  default     = null
}

variable "tag_catalog" {
  description = "Tag the Glue catalog database. Off on Floci, which accepts Glue tags but doesn't keep them, so every plan would show them as a change."
  type        = bool
  default     = true
}

variable "noncurrent_version_days" {
  description = "Days to keep overwritten or deleted object versions in the lake before they expire."
  type        = number
  default     = 30
}

variable "allow_destroy" {
  description = "Let terraform destroy remove a non-empty bucket and the state table. True only for disposable environments."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Extra tags for every resource."
  type        = map(string)
  default     = {}
}

variable "raw_retention_days" {
  description = "Days to keep files in the raw landing (raw/). Bronze can be rebuilt from raw within this window."
  type        = number
  default     = 60
}
