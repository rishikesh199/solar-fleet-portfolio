resource "aws_sns_topic" "alerts" {
  name              = "${var.project_name}-alerts-${var.environment}"
  kms_master_key_id = var.kms_key_arn
}

resource "aws_sns_topic" "dq" {
  name              = "${var.project_name}-data-quality-${var.environment}"
  kms_master_key_id = var.kms_key_arn
}

resource "aws_sns_topic_subscription" "alerts_email" {
  count     = (var.alert_email != null && var.alert_email != "" && var.alert_email != "solar-fleet-dev@noreply.com" && !can(regex("noreply", var.alert_email))) ? 1 : 0
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}
