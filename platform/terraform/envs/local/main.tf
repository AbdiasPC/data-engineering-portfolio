# Local environment: the retail storage on Floci, the AWS emulator running in
# Docker on your machine (make infra-up). No AWS account and no real keys:
# Floci accepts any credentials, so these are fixed placeholder values.
#
# State is kept in this folder (terraform.tfstate, git-ignored). The aws
# environment, added for the cloud window, keeps its state in S3 instead.

terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

variable "floci_endpoint" {
  description = "Where Floci listens."
  type        = string
  default     = "http://localhost:4566"
}

provider "aws" {
  region     = "us-east-1"
  access_key = "test"
  secret_key = "test"

  # Floci has no account, metadata service or STS identity to check.
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true

  # Every service this configuration uses must point at Floci.
  endpoints {
    s3       = var.floci_endpoint
    dynamodb = var.floci_endpoint
    glue     = var.floci_endpoint
  }
}

module "retail_data" {
  source = "../../modules/retail_data"

  environment      = "local"
  lake_bucket_name = "retail-lake"

  # Floci's default account: it has no STS to ask for one
  catalog_account_id = "000000000000"

  # Floci doesn't keep Glue tags, so they'd show as a change on every plan
  tag_catalog = false

  # Disposable: `make infra-destroy` may empty the lake
  allow_destroy = true
}

module "data_ops" {
  source = "../../modules/data_ops"

  catalog_account_id = "000000000000"
  tag_catalog        = false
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
