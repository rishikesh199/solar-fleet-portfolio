output "alerts_topic_arn" {
  value = aws_sns_topic.alerts.arn
}
output "dq_topic_arn" {
  value = aws_sns_topic.dq.arn
}
