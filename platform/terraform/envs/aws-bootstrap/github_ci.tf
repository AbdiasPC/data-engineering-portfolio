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
# Both are limited to the resources envs/aws manages. EC2 can't be limited by
# name, so changes there need the project tag (see ec2_change_actions).

variable "github_repository" {
  description = "owner/name of the repository whose workflows may use these roles."
  type        = string
  default     = "AbdiasPC/data-engineering-portfolio"
}

# GitHub's token names the repository with its permanent numeric IDs as well as
# its name (repositories created after July 15, 2026 use this "immutable
# subject" format). A renamed or re-created repository with the same name can't
# match, because its IDs differ. From GET /repos/<owner>/<repo>: .owner.id and .id
variable "github_owner_id" {
  description = "Numeric ID of the repository owner on GitHub."
  type        = number
  default     = 48920867
}

variable "github_repository_id" {
  description = "Numeric ID of the repository on GitHub."
  type        = number
  default     = 1483967251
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
  ops_database   = "arn:aws:glue:${var.region}:${local.account}:database/data_ops"
  workgroup      = "arn:aws:athena:${var.region}:${local.account}:workgroup/retail"
  alerts_topic   = "arn:aws:sns:${var.region}:${local.account}:retail-alerts"
  quiet_alarm    = "arn:aws:cloudwatch:${var.region}:${local.account}:alarm:retail-pipeline-quiet"

  # The runtime (module retail_runtime): its database, subnet group and final
  # snapshot share the retail-runtime-store name; RDS uses the default
  # parameter and option groups.
  rds_resources = [
    "arn:aws:rds:${var.region}:${local.account}:db:retail-runtime-store",
    "arn:aws:rds:${var.region}:${local.account}:subgrp:retail-runtime-store",
    "arn:aws:rds:${var.region}:${local.account}:snapshot:retail-runtime-store-*",
    "arn:aws:rds:${var.region}:${local.account}:pg:default.*",
    "arn:aws:rds:${var.region}:${local.account}:og:default:*",
  ]
  ami_parameter = "arn:aws:ssm:${var.region}::parameter/aws/service/ami-amazon-linux-latest/*"
  this_region   = { test = "StringEquals", variable = "aws:RequestedRegion", values = [var.region] }
  ours          = { test = "StringEquals", variable = "aws:ResourceTag/project", values = ["data-engineering-portfolio"] }

  # Changing or removing EC2 resources needs the project tag, so CI can't touch
  # anything this code didn't create. Creating them is limited to the Region.
  ec2_create_actions = [
    "ec2:RunInstances", "ec2:CreateSecurityGroup", "ec2:CreateTags",
    "ec2:AuthorizeSecurityGroupIngress", "ec2:AuthorizeSecurityGroupEgress",
  ]
  ec2_change_actions = [
    "ec2:TerminateInstances", "ec2:StopInstances", "ec2:StartInstances",
    "ec2:ModifyInstanceAttribute", "ec2:ModifyInstanceMetadataOptions",
    "ec2:ModifyInstanceCreditSpecification", "ec2:ModifyInstanceMaintenanceOptions",
    "ec2:ModifyVolume", "ec2:DeleteTags", "ec2:DeleteSecurityGroup",
    "ec2:RevokeSecurityGroupIngress", "ec2:RevokeSecurityGroupEgress",
    "ec2:ModifySecurityGroupRules", "ec2:UpdateSecurityGroupRuleDescriptionsIngress",
    "ec2:UpdateSecurityGroupRuleDescriptionsEgress",
    "ec2:AssociateIamInstanceProfile", "ec2:ReplaceIamInstanceProfileAssociation",
  ]

  # Pull requests from this repository (GitHub gives fork PRs no token) and
  # pushes to main may plan; only jobs in the protected environment may apply.
  # owner@owner_id/repo@repo_id is GitHub's immutable subject format.
  owner_name     = split("/", var.github_repository)[0]
  repo_name      = split("/", var.github_repository)[1]
  subject_repo   = "repo:${local.owner_name}@${var.github_owner_id}/${local.repo_name}@${var.github_repository_id}"
  plan_subjects  = ["${local.subject_repo}:pull_request", "${local.subject_repo}:ref:refs/heads/main"]
  apply_subjects = ["${local.subject_repo}:environment:${var.github_environment}"]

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
    resources = [local.glue_catalog, local.glue_database, local.ops_database]
  }
  statement {
    sid       = "ReadWorkgroup"
    actions   = ["athena:GetWorkGroup", "athena:ListTagsForResource"]
    resources = [local.workgroup]
  }
  statement {
    # EC2 Describe calls can't be limited to resources
    sid       = "ReadRuntime"
    actions   = ["ec2:Describe*", "rds:DescribeDBInstances", "rds:DescribeDBSubnetGroups", "rds:ListTagsForResource"]
    resources = ["*"]
  }
  statement {
    sid       = "ReadAlerts"
    actions   = ["sns:GetTopicAttributes", "sns:ListTagsForResource", "sns:GetDataProtectionPolicy", "cloudwatch:DescribeAlarms", "cloudwatch:ListTagsForResource"]
    resources = [local.alerts_topic, local.quiet_alarm]
  }
  statement {
    sid       = "ReadImage"
    actions   = ["ssm:GetParameter", "ssm:GetParameters"]
    resources = [local.ami_parameter]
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
    resources = [local.glue_catalog, local.glue_database, local.ops_database]
  }
  statement {
    sid       = "ManageWorkgroup"
    actions   = ["athena:*"]
    resources = [local.workgroup]
  }
  statement {
    sid       = "CreateRuntime"
    actions   = local.ec2_create_actions
    resources = ["*"]
    condition {
      test     = local.this_region.test
      variable = local.this_region.variable
      values   = local.this_region.values
    }
  }
  statement {
    sid       = "ChangeRuntime"
    actions   = local.ec2_change_actions
    resources = ["*"]
    condition {
      test     = local.ours.test
      variable = local.ours.variable
      values   = local.ours.values
    }
  }
  statement {
    # Only the runtime's instance profile, and only to EC2
    sid       = "AttachRuntimeRole"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.runtime.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ec2.amazonaws.com"]
    }
  }
  statement {
    sid       = "ManageAlerts"
    actions   = ["sns:CreateTopic", "sns:DeleteTopic", "sns:SetTopicAttributes", "sns:TagResource", "sns:UntagResource", "cloudwatch:PutMetricAlarm", "cloudwatch:DeleteAlarms", "cloudwatch:TagResource", "cloudwatch:UntagResource"]
    resources = [local.alerts_topic, local.quiet_alarm]
  }
  statement {
    sid       = "ManageStore"
    actions   = ["rds:*"]
    resources = local.rds_resources
  }
  statement {
    # RDS creates and deletes the store's password secret as the caller
    sid       = "StorePassword"
    actions   = ["secretsmanager:CreateSecret", "secretsmanager:TagResource", "secretsmanager:DeleteSecret", "secretsmanager:DescribeSecret", "secretsmanager:RotateSecret"]
    resources = [local.rds_secrets]
  }
  statement {
    # The encrypted disk, database and secret use the account's AWS managed
    # keys (aws/ebs, aws/rds, aws/secretsmanager); the caller must be allowed
    # to use them, only through those three services
    sid       = "UseManagedKeys"
    actions   = ["kms:DescribeKey", "kms:CreateGrant", "kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
    resources = ["arn:aws:kms:${var.region}:${local.account}:key/*"]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["ec2.${var.region}.amazonaws.com", "rds.${var.region}.amazonaws.com", "secretsmanager.${var.region}.amazonaws.com"]
    }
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
