resource "random_id" "prod_suffix" {
  byte_length = 4
}

resource "aws_s3_bucket" "prod_bucket" {
  bucket = "${var.project_name}-data-${var.environment}-${random_id.prod_suffix.hex}"

  tags = {
    Name        = "${var.project_name}-data-${var.environment}-${random_id.prod_suffix.hex}"
    Environment = var.environment
  }
}

resource "aws_s3_bucket_versioning" "prod_versioning" {
  bucket = aws_s3_bucket.prod_bucket.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "prod_encryption" {
  bucket = aws_s3_bucket.prod_bucket.id
  rule {
    apply_server_side_encryption_by_default {
      kms_master_key_id = aws_kms_key.prod_key.arn
      sse_algorithm     = "aws:kms"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "prod_pab" {
  bucket                  = aws_s3_bucket.prod_bucket.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "prod_lifecycle" {
  bucket = aws_s3_bucket.prod_bucket.id

  rule {
    id     = "abort-incomplete-multipart"
    status = "Enabled"
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  rule {
    id     = "transition-raw-to-ia"
    status = "Enabled"
    filter {
      prefix = "raw/"
    }
    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }
  }
}

resource "aws_s3_bucket_policy" "prod_tls_only" {
  bucket = aws_s3_bucket.prod_bucket.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "EnforceTLSRequestsOnly"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/*"
        ]
        Condition = {
          Bool = {
            "aws:SecureTransport" = "false"
          }
        }
      },
      {
        Sid    = "DenyDevPrincipalsFromProdS3"
        Effect = "Deny"
        Principal = {
          AWS = [
            "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/solar-fleet-glue-execution-dev",
            "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/solar-fleet-lambda-execution-dev",
            "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/solar-fleet-stepfunctions-dev",
            "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/solar-fleet-codebuild-execution-dev"
          ]
        }
        Action = "s3:*"
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/*"
        ]
      },
      {
        Sid       = "DenyNonProdRolePatternsFromProdS3"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/*"
        ]
        Condition = {
          ArnLike = {
            "aws:PrincipalArn" = [
              "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.project_name}-*-dev",
              "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.project_name}-*-dev-role",
              "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.project_name}-*-canary-role"
            ]
          }
        }
      },
      {
        Sid    = "AllowLakeFormationDataAccess"
        Effect = "Allow"
        Principal = {
          AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/aws-service-role/lakeformation.amazonaws.com/AWSServiceRoleForLakeFormationDataAccess"
        }
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/*"
        ]
      }
    ]
  })
}

locals {
  prod_prefixes = [
    "raw/",
    "bronze/",
    "silver/",
    "gold/",
    "quarantine/",
    "lineage/",
    "temp/"
  ]
}

resource "aws_s3_object" "prefix_markers" {
  for_each = toset(local.prod_prefixes)
  bucket   = aws_s3_bucket.prod_bucket.id
  key      = each.value
  content  = ""
}
