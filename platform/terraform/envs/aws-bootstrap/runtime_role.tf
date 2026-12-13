# The identity of the runtime VM (envs/aws, module retail_runtime). It lives
# here, with the CI roles, so permissions only change from a laptop: CI can
# attach this instance profile to the VM but can't change what it allows.
#
# Containers on the VM (Airflow tasks, Superset) get these credentials from the
# instance metadata service, rotated by AWS. No login, no keys, no expiry.

locals {
  runtime_role    = "retail-runtime"
  athena_catalog  = "arn:aws:athena:${var.region}:${local.account}:datacatalog/AwsDataCatalog"
  catalog_tables  = ["arn:aws:glue:${var.region}:${local.account}:table/retail_lake/*", "arn:aws:glue:${var.region}:${local.account}:table/data_ops/*"]
  store_db        = "arn:aws:rds:${var.region}:${local.account}:db:retail-runtime-store"
  rds_secrets     = "arn:aws:secretsmanager:${var.region}:${local.account}:secret:rds!db-*"
  lake_objects    = "${local.lake_bucket}/*"
  results_objects = "${local.results_bucket}/*"
}

data "aws_iam_policy_document" "runtime_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

# What the pipeline and Superset do, and nothing else
data "aws_iam_policy_document" "runtime" {
  statement {
    sid       = "ListBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [local.lake_bucket, local.results_bucket]
  }
  statement {
    sid       = "ReadWriteLakeAndResults"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    resources = [local.lake_objects, local.results_objects]
  }
  statement {
    sid       = "Watermarks"
    actions   = ["dynamodb:DescribeTable", "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:Query"]
    resources = [local.table]
  }
  statement {
    sid = "CatalogTables"
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
      "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition",
      "glue:BatchCreatePartition", "glue:CreatePartition", "glue:UpdatePartition",
      "glue:DeletePartition", "glue:BatchDeletePartition",
    ]
    resources = concat([local.glue_catalog, local.glue_database, local.ops_database], local.catalog_tables)
  }
  statement {
    sid = "Queries"
    actions = [
      "athena:StartQueryExecution", "athena:StopQueryExecution", "athena:GetQueryExecution",
      "athena:GetQueryResults", "athena:GetQueryRuntimeStatistics", "athena:ListQueryExecutions",
      "athena:GetWorkGroup", "athena:BatchGetQueryExecution",
    ]
    resources = [local.workgroup]
  }
  statement {
    # Superset lists databases and tables through Athena; the calls name the
    # catalog, and the workgroup when one is set
    sid       = "QueryCatalog"
    actions   = ["athena:GetDataCatalog", "athena:ListDatabases", "athena:GetDatabase", "athena:ListTableMetadata", "athena:GetTableMetadata"]
    resources = [local.athena_catalog, local.workgroup]
  }
  statement {
    # Find the store database and read the password RDS keeps for it
    sid       = "FindStore"
    actions   = ["rds:DescribeDBInstances"]
    resources = [local.store_db]
  }
  statement {
    sid       = "StorePassword"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [local.rds_secrets]
  }
  statement {
    # dataplat.alerts: a failed run emails through the topic (envs/aws, module
    # retail_alerts) ...
    sid       = "Alert"
    actions   = ["sns:Publish"]
    resources = [local.alerts_topic]
  }
  statement {
    # ... and each good run adds to the heartbeat metric the alarm watches.
    # PutMetricData takes no resource; the condition keeps it to one namespace.
    sid       = "Heartbeat"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Retail"]
    }
  }
  statement {
    # dataplat.costs: the daily bill by service, for the data operations
    # dashboard. Cost Explorer has no resources to scope to; each call is $0.01.
    sid       = "Costs"
    actions   = ["ce:GetCostAndUsage"]
    resources = ["*"]
  }
}

resource "aws_iam_role" "runtime" {
  name                 = local.runtime_role
  description          = "The retail runtime VM: pipeline and Superset on the lake, the store's password"
  assume_role_policy   = data.aws_iam_policy_document.runtime_trust.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "runtime" {
  name   = "retail-pipeline"
  role   = aws_iam_role.runtime.id
  policy = data.aws_iam_policy_document.runtime.json
}

# Systems Manager sessions: how people reach the VM, with no open port
resource "aws_iam_role_policy_attachment" "runtime_ssm" {
  role       = aws_iam_role.runtime.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "runtime" {
  name = local.runtime_role
  role = aws_iam_role.runtime.name
}

# RDS needs its service-linked role before the first database; creating it
# here keeps iam:CreateServiceLinkedRole away from CI.
resource "aws_iam_service_linked_role" "rds" {
  aws_service_name = "rds.amazonaws.com"
}

output "runtime_instance_profile" {
  value = aws_iam_instance_profile.runtime.name
}
