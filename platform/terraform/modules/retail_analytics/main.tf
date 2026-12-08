# Query layer for the retail scenario on AWS: an Athena workgroup and the bucket
# where it writes query results. The tables Athena reads are registered in the
# Glue catalog by the pipeline (retail.publish), from the gold models dbt builds.
#
# Cost guard: Athena bills by data scanned, so the workgroup cancels any query
# that would scan more than bytes_scanned_cutoff_per_query, and users can't
# override the workgroup's settings.

locals {
  tags = merge(
    {
      project     = "data-engineering-portfolio"
      scenario    = "01-retail-ecommerce"
      environment = var.environment
      managed_by  = "terraform"
    },
    var.tags,
  )
}

resource "aws_s3_bucket" "results" {
  bucket        = var.results_bucket_name
  force_destroy = var.allow_destroy
  tags          = merge(local.tags, { purpose = "athena-results" })
}

resource "aws_s3_bucket_public_access_block" "results" {
  bucket                  = aws_s3_bucket.results.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "results" {
  bucket = aws_s3_bucket.results.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Query results are throwaway copies: they expire after a few days.
resource "aws_s3_bucket_lifecycle_configuration" "results" {
  bucket = aws_s3_bucket.results.id

  rule {
    id     = "expire-query-results"
    status = "Enabled"

    filter {}

    expiration {
      days = var.results_retention_days
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_athena_workgroup" "this" {
  name          = var.workgroup_name
  description   = "Retail scenario queries over the gold tables, with a scan limit per query."
  force_destroy = var.allow_destroy
  tags          = local.tags

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.bytes_scanned_cutoff_per_query

    engine_version {
      selected_engine_version = "AUTO"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.results.bucket}/results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
