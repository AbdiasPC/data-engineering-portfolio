output "topic_arn" {
  description = "Where alerts are published (RETAIL_ALERTS_TOPIC_ARN)."
  value       = aws_sns_topic.alerts.arn
}

output "alarm_name" {
  value = aws_cloudwatch_metric_alarm.quiet.alarm_name
}
