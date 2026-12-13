# Alerts for the retail pipeline: an SNS topic, and an alarm for when the
# pipeline goes quiet.
#
# * A run with a failed task publishes to the topic right away (the DAG's
#   fail_if_a_task_failed task, dataplat.alerts failed).
# * Every run that finishes with no failed task adds 1 to the metric
#   Retail/SuccessfulRuns (the DAG's heartbeat task). The alarm fires when the
#   metric stays empty for `quiet_hours` hours in a row: failing runs, a stuck
#   scheduler, Airflow or the VM down all look like that. It emails again
#   when runs come back.
#
# Who gets the email is not in this code (the repository is public): subscribe
# an address once with `make alerts-subscribe EMAIL=…` and confirm the link
# AWS sends. make project-pause turns the alarm's actions off while paused.

locals {
  tags = merge(
    {
      project     = "data-engineering-portfolio"
      scenario    = "01-retail-ecommerce"
      environment = "aws"
      managed_by  = "terraform"
    },
    var.tags,
  )
}

resource "aws_sns_topic" "alerts" {
  name = var.topic_name
  tags = local.tags
}

resource "aws_cloudwatch_metric_alarm" "quiet" {
  alarm_name        = var.alarm_name
  alarm_description = "No run of retail_daily finished without a failed task for ${var.quiet_hours} hours. Check make project-status, then the runs in Airflow (make vm-airflow-ui)."

  namespace   = var.metrics_namespace
  metric_name = "SuccessfulRuns"
  dimensions  = { Dag = "retail_daily" }
  statistic   = "Sum"
  period      = 3600

  evaluation_periods  = var.quiet_hours
  datapoints_to_alarm = var.quiet_hours
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  # No data is the signal: a silent pipeline sends no metric at all
  treat_missing_data = "breaching"

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]
  tags          = local.tags
}
