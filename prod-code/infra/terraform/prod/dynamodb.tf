resource "aws_dynamodb_table" "ingestion_control" {
  name         = "${var.project_name}-ingestion-control-${var.environment}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "source_name"
  range_key    = "dataset_name"

  attribute {
    name = "source_name"
    type = "S"
  }

  attribute {
    name = "dataset_name"
    type = "S"
  }

  ttl {
    attribute_name = "ttl_expiry"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.prod_key.arn
  }

  tags = {
    Name        = "${var.project_name}-ingestion-control-${var.environment}"
    Environment = var.environment
  }
}

resource "aws_dynamodb_table" "audit_log" {
  name         = "${var.project_name}-audit-log-${var.environment}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "run_id"
  range_key    = "timestamp"

  attribute {
    name = "run_id"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "S"
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.prod_key.arn
  }

  tags = {
    Name        = "${var.project_name}-audit-log-${var.environment}"
    Environment = var.environment
  }
}
