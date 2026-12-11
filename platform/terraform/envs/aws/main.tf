# AWS environment: the same retail storage as envs/local, on the real account,
# plus the Athena query layer and the runtime (a VM and the store database on
# RDS), which only this environment has.
#
# Credentials come from the AWS CLI login (make aws-login): short-lived, rotated
# by the CLI, no access keys anywhere. State lives in the S3 bucket created by
# envs/aws-bootstrap; make aws-init passes its name, since it holds the account ID.

terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # bucket and region come from make aws-init. The lock is a file next to the
  # state (no DynamoDB table needed since Terraform 1.10).
  backend "s3" {
    key          = "retail-ecommerce/aws.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}

variable "region" {
  description = "The project's home Region (set by make through TF_VAR_region)."
  type        = string
  default     = "us-east-2"
}

variable "allow_destroy" {
  description = "Lift the deletion protection so make aws-destroy can remove everything, data included."
  type        = bool
  default     = false
}

provider "aws" {
  region = var.region
}

data "aws_caller_identity" "current" {}

module "retail_data" {
  source = "../../modules/retail_data"

  environment = "aws"

  # Bucket names are global: the account ID and Region make this one unique.
  lake_bucket_name = "retail-lake-${data.aws_caller_identity.current.account_id}-${var.region}"

  allow_destroy = var.allow_destroy
}

# Monitoring tables shared by every project (retail_executions, ...)
module "data_ops" {
  source = "../../modules/data_ops"
}

# Athena over the gold tables that make publish writes to the lake
module "retail_analytics" {
  source = "../../modules/retail_analytics"

  results_bucket_name = "retail-athena-results-${data.aws_caller_identity.current.account_id}-${var.region}"
  allow_destroy       = var.allow_destroy
}

# Where the pipeline runs: the VM (Airflow and Superset) and the store database.
# The VM's role and instance profile come from envs/aws-bootstrap.
module "retail_runtime" {
  source = "../../modules/retail_runtime"

  instance_profile_name = "retail-runtime"
  allow_destroy         = var.allow_destroy
}

# Email when a run fails, and when no run has succeeded for three hours
module "retail_alerts" {
  source = "../../modules/retail_alerts"
}

output "lake_url" {
  value = module.retail_data.lake_url
}

output "state_url" {
  value = module.retail_data.state_url
}

output "catalog_database" {
  value = module.retail_data.catalog_database
}

output "ops_database" {
  value = module.data_ops.database
}

output "athena_workgroup" {
  value = module.retail_analytics.workgroup
}

output "athena_results_url" {
  value = module.retail_analytics.results_url
}

output "runtime_instance_id" {
  value = module.retail_runtime.instance_id
}

output "store_db_identifier" {
  value = module.retail_runtime.db_identifier
}

output "store_db_endpoint" {
  value = module.retail_runtime.db_endpoint
}

output "store_db_secret_arn" {
  value = module.retail_runtime.db_secret_arn
}

output "alerts_topic_arn" {
  value = module.retail_alerts.topic_arn
}
