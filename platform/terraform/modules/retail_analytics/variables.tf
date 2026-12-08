variable "environment" {
  description = "Where this runs. Used in tags."
  type        = string
  default     = "aws"
}

variable "workgroup_name" {
  description = "Athena workgroup for the scenario's queries."
  type        = string
  default     = "retail"
}

variable "results_bucket_name" {
  description = "S3 bucket for Athena query results. Bucket names are global, so add a unique suffix."
  type        = string
}

variable "results_retention_days" {
  description = "Days to keep query results before they expire."
  type        = number
  default     = 7
}

variable "bytes_scanned_cutoff_per_query" {
  description = "Athena cancels any query that would scan more than this many bytes (minimum 10 MB). Athena bills about USD 5 per TB scanned, so 1 GB caps a query at about half a cent."
  type        = number
  default     = 1073741824

  validation {
    condition     = var.bytes_scanned_cutoff_per_query >= 10485760
    error_message = "Athena's minimum scan limit is 10 MB (10485760 bytes)."
  }
}

variable "allow_destroy" {
  description = "Let terraform destroy remove the results bucket and workgroup even when they hold results or saved queries."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Extra tags for every resource."
  type        = map(string)
  default     = {}
}
