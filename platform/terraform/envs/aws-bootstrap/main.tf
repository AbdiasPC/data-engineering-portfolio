# Bootstrap for the aws environment, applied only from a laptop with
# `make aws-bootstrap`:
#
# * the S3 bucket that keeps Terraform's own state (it has to exist before
#   envs/aws can use it);
# * the roles GitHub Actions uses for envs/aws (github_ci.tf), so CI can never
#   widen its own permissions.
#
# This folder's state stays local (git-ignored). Nothing here changes often.
#
# Credentials come from the AWS CLI login (make aws-login); there are no keys.

terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

variable "region" {
  description = "The project's home Region (set by make through TF_VAR_region)."
  type        = string
  default     = "us-east-2"
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      project    = "data-engineering-portfolio"
      purpose    = "terraform-bootstrap"
      managed_by = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

# Bucket names are global: the account ID and Region make this one unique.
resource "aws_s3_bucket" "state" {
  bucket = "dep-tfstate-${data.aws_caller_identity.current.account_id}-${var.region}"

  # Losing the state means Terraform forgets what it built.
  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Every state write is kept as a version, so a bad apply can be rolled back.
resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket     = aws_s3_bucket.state.id
  depends_on = [aws_s3_bucket_versioning.state]

  rule {
    id     = "expire-old-state-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

output "state_bucket" {
  description = "Passed to envs/aws as its backend bucket (make aws-init)."
  value       = aws_s3_bucket.state.bucket
}
