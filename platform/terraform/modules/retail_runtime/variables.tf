variable "name" {
  description = "Name for the VM and prefix for the database and security groups."
  type        = string
  default     = "retail-runtime"
}

variable "instance_profile_name" {
  description = "Instance profile for the VM (created by envs/aws-bootstrap)."
  type        = string
}

variable "instance_type" {
  description = "VM size. 4 GiB fits Airflow and Superset side by side. The account's Free plan only launches free-tier types; c7i-flex.large is the one with 4 GiB."
  type        = string
  default     = "c7i-flex.large"
}

variable "disk_gb" {
  description = "Size of the VM's disk (images, Olist files, logs)."
  type        = number
  default     = 30
}

variable "availability_zone" {
  description = "Zone for the VM and the database. Null means the Region's first zone."
  type        = string
  default     = null
}

variable "postgres_version" {
  description = "PostgreSQL major version for the store (same as the local container)."
  type        = string
  default     = "16"
}

variable "db_instance_class" {
  description = "Database size."
  type        = string
  default     = "db.t4g.micro"
}

variable "db_storage_gb" {
  description = "Database storage."
  type        = number
  default     = 20
}

variable "allow_destroy" {
  description = "Lift the database's deletion protection and skip its final snapshot."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Extra tags for every resource."
  type        = map(string)
  default     = {}
}
