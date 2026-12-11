variable "topic_name" {
  description = "SNS topic the alerts go to."
  type        = string
  default     = "retail-alerts"
}

variable "alarm_name" {
  description = "Name of the alarm for a quiet pipeline."
  type        = string
  default     = "retail-pipeline-quiet"
}

variable "metrics_namespace" {
  description = "CloudWatch namespace of the heartbeat metric (RETAIL_METRICS_NAMESPACE)."
  type        = string
  default     = "Retail"
}

variable "quiet_hours" {
  description = "Hours in a row with no successful run before the alarm fires. The DAG runs hourly."
  type        = number
  default     = 3
}

variable "tags" {
  description = "Extra tags for every resource."
  type        = map(string)
  default     = {}
}
