# Storage for the retail scenario: the lake bucket, the extraction state table
# and the catalog database. The pipeline only reads and writes these; it never
# creates them, so what exists is always what this code says.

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

# --- Data lake -----------------------------------------------------------------

resource "aws_s3_bucket" "lake" {
  bucket        = var.lake_bucket_name
  force_destroy = var.allow_destroy
  tags          = merge(local.tags, { layers = "raw-bronze-silver-gold" })
}

# Nothing in the lake is public, ever.
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Encrypted at rest with S3-managed keys (no KMS cost).
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Versioning: an overwritten or deleted file can be recovered...
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

# ...for a limited time, so old versions don't pile up storage cost.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket     = aws_s3_bucket.lake.id
  depends_on = [aws_s3_bucket_versioning.lake]

  rule {
    id     = "expire-old-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = var.noncurrent_version_days
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  # raw/ is the untouched landing: bronze is loaded from it right away, so it
  # only needs to live long enough to rebuild bronze after a mistake.
  rule {
    id     = "expire-raw-landing"
    status = "Enabled"

    filter {
      prefix = "raw/"
    }

    expiration {
      days = var.raw_retention_days
    }
  }
}

# --- Extraction state ------------------------------------------------------------

# One item per source table: its watermark and the lock that stops two
# extractions of the same table from running at once.
resource "aws_dynamodb_table" "state" {
  name                        = var.state_table_name
  billing_mode                = "PAY_PER_REQUEST"
  hash_key                    = "source_table"
  deletion_protection_enabled = !var.allow_destroy
  tags                        = local.tags

  attribute {
    name = "source_table"
    type = "S"
  }

  # Watermarks are small but losing them means a full re-extraction.
  point_in_time_recovery {
    enabled = true
  }
}

# --- Catalog ---------------------------------------------------------------------

# Athena reads table definitions from here (tables arrive with the cloud step).
resource "aws_glue_catalog_database" "lake" {
  catalog_id  = var.catalog_account_id
  name        = var.catalog_database_name
  description = "Retail scenario data lake, ${var.environment}"
  tags        = var.tag_catalog ? local.tags : {}
}
