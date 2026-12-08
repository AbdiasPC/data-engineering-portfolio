# What GitHub Actions may do on this account, signed in through OIDC: GitHub
# issues each job a short-lived token, AWS checks it against this provider and
# hands back role credentials for that job only. No access key is stored in
# GitHub.
#
# These roles live here, in the bootstrap, which is applied only from a
# laptop: CI can use them but can never change its own permissions.
#
#   dep-github-plan   pull requests and pushes to main: read-only, runs
#                     `terraform plan` (without taking the state lock)
#   dep-github-apply  only jobs in the GitHub environment "aws", which needs a
#                     reviewer's approval: carries out the reviewed plan
#
# Both are limited to the resources envs/aws manages.

variable "github_repository" {
  description = "owner/name of the repository whose workflows may use these roles."
  type        = string
  default     = "AbdiasPC/data-engineering-portfolio"
}

variable "github_environment" {
  description = "GitHub environment whose jobs may apply (protect it with required reviewers)."
  type        = string
  default     = "aws"
}

locals {
  account = data.aws_caller_identity.current.account_id
  suffix  = "${local.account}-${var.region}"

  lake_bucket    = "arn:aws:s3:::retail-lake-${local.suffix}"
  results_bucket = "arn:aws:s3:::retail-athena-results-${local.suffix}"
  state_prefix   = "${aws_s3_bucket.state.arn}/retail-ecommerce/*"
  table          = "arn:aws:dynamodb:${var.region}:${local.account}:table/etl_control"
  glue_catalog   = "arn:aws:glue:${var.region}:${local.account}:catalog"
  glue_database  = "arn:aws:glue:${var.region}:${local.account}:database/retail_lake"
  workgroup      = "arn:aws:athena:${var.region}:${local.account}:workgroup/retail"

  # Pull requests from this repository (GitHub gives fork PRs no token) and
  # pushes to main may plan; only jobs in the protected environment may apply.
  plan_subjects  = ["repo:${var.github_repository}:pull_request", "repo:${var.github_repository}:ref:refs/heads/main"]
  apply_subjects = ["repo:${var.github_repository}:environment:${var.github_environment}"]

  bucket_read_actions = ["s3:GetBucket*", "s3:GetLifecycleConfiguration", "s3:GetEncryptionConfiguration", "s3:GetReplicationConfiguration", "s3:GetAccelerateConfiguration", "s3:ListBucket"]
  catalog_actions     = ["glue:CreateDatabase", "glue:UpdateDatabase", "glue:DeleteDatabase", "glue:TagResource", "glue:UntagResource"]
}

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

# --- Who may assume each role ------------------------------------------------

data "aws_iam_policy_document" "trust_plan" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = local.plan_subjects
    }
  }
}

data "aws_iam_policy_document" "trust_apply" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # Only jobs that ran in the protected environment, so after an approval
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = local.apply_subjects
    }
  }
}

# --- What each role may do ---------------------------------------------------

# Everything `terraform plan` reads: the state, and the settings of each
# resource envs/aws manages. Not the data in the lake.
data "aws_iam_policy_document" "read" {
  statement {
    sid       = "ReadState"
    actions   = ["s3:GetObject"]
    resources = [local.state_prefix]
  }
  statement {
    sid       = "ListState"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.state.arn]
  }
  statement {
    sid       = "ReadBucketSettings"
    actions   = local.bucket_read_actions
    resources = [local.lake_bucket, local.results_bucket]
  }
  statement {
    sid       = "ReadTable"
    actions   = ["dynamodb:Describe*", "dynamodb:ListTagsOfResource", "dynamodb:GetResourcePolicy"]
    resources = [local.table]
  }
  statement {
    sid       = "ReadCatalog"
    actions   = ["glue:GetDatabase", "glue:GetTags"]
    resources = [local.glue_catalog, local.glue_database]
  }
  statement {
    sid       = "ReadWorkgroup"
    actions   = ["athena:GetWorkGroup", "athena:ListTagsForResource"]
    resources = [local.workgroup]
  }
}

# Changing those same resources, and the state lock. Applied only after a
# reviewer approves the job in the GitHub environment.
data "aws_iam_policy_document" "write" {
  statement {
    sid       = "WriteState"
    actions   = ["s3:PutObject", "s3:DeleteObject"]
    resources = [local.state_prefix]
  }
  statement {
    sid       = "ManageBuckets"
    actions   = ["s3:*"]
    resources = [local.lake_bucket, local.results_bucket]
  }
  statement {
    sid       = "ManageTable"
    actions   = ["dynamodb:*"]
    resources = [local.table]
  }
  statement {
    sid       = "ManageCatalog"
    actions   = local.catalog_actions
    resources = [local.glue_catalog, local.glue_database]
  }
  statement {
    sid       = "ManageWorkgroup"
    actions   = ["athena:*"]
    resources = [local.workgroup]
  }
}

resource "aws_iam_role" "plan" {
  name                 = "dep-github-plan"
  description          = "GitHub Actions: terraform plan for envs/aws (read-only)"
  assume_role_policy   = data.aws_iam_policy_document.trust_plan.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "plan_read" {
  name   = "read-managed-resources"
  role   = aws_iam_role.plan.id
  policy = data.aws_iam_policy_document.read.json
}

resource "aws_iam_role" "apply" {
  name                 = "dep-github-apply"
  description          = "GitHub Actions: apply the reviewed plan for envs/aws (environment ${var.github_environment})"
  assume_role_policy   = data.aws_iam_policy_document.trust_apply.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "apply_read" {
  name   = "read-managed-resources"
  role   = aws_iam_role.apply.id
  policy = data.aws_iam_policy_document.read.json
}

resource "aws_iam_role_policy" "apply_write" {
  name   = "change-managed-resources"
  role   = aws_iam_role.apply.id
  policy = data.aws_iam_policy_document.write.json
}

output "github_plan_role" {
  value = aws_iam_role.plan.arn
}

output "github_apply_role" {
  value = aws_iam_role.apply.arn
}
