resource "aws_sns_topic" "alerts" {
  name              = "${var.project_name}-alerts-${var.environment}"
  kms_master_key_id = aws_kms_key.prod_key.arn

  tags = {
    Name        = "${var.project_name}-alerts-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_sns_topic" "dq" {
  name              = "${var.project_name}-data-quality-${var.environment}"
  kms_master_key_id = aws_kms_key.prod_key.arn

  tags = {
    Name        = "${var.project_name}-data-quality-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_sns_topic_subscription" "alerts_email" {
  count     = var.alert_email != "" ? 1 : 0
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email

  lifecycle {
    precondition {
      condition     = !can(regex("\\.(internal|invalid|example)$", lower(trimspace(var.alert_email)))) && !endswith(lower(trimspace(var.alert_email)), "@noreply.com")
      error_message = "Refusing to subscribe placeholder/internal alert_email in PROD; provide a real operational mailbox."
    }
  }
}

resource "aws_sns_topic_policy" "alerts_policy" {
  arn = aws_sns_topic.alerts.arn

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowEventBridgeAndCloudWatchPublish"
        Effect = "Allow"
        Principal = {
          Service = [
            "events.amazonaws.com",
            "cloudwatch.amazonaws.com"
          ]
        }
        Action   = "sns:Publish"
        Resource = aws_sns_topic.alerts.arn
        Condition = {
          StringEquals = {
            "aws:SourceAccount" = data.aws_caller_identity.current.account_id
          }
        }
      }
    ]
  })
}

