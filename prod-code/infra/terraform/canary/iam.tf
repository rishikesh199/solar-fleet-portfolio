# Dedicated IAM Role and Policies for Isolated NSRDB Canary Lambda
resource "aws_iam_role" "canary_lambda_role" {
  name = "${var.project_name}-nsrdb-canary-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "canary_lambda_policy" {
  name = "canary-nsrdb-lambda-isolated-policy"
  role = aws_iam_role.canary_lambda_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "CloudWatchLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:${var.aws_region}:${var.account_id}:log-group:/aws/lambda/${var.project_name}-nsrdb-canary:*"
      },
      {
        Sid    = "NRELSecretReadOnly"
        Effect = "Allow"
        Action = [
          "secretsmanager:GetSecretValue"
        ]
        Resource = "arn:aws:secretsmanager:${var.aws_region}:${var.account_id}:secret:${var.project_name}/nrel-api-key-prod*"
      },
      {
        Sid    = "KMSDecryptAndGenerate"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey"
        ]
        Resource = var.kms_key_arn
      },
      {
        Sid    = "S3CanarySandboxWriteOnly"
        Effect = "Allow"
        Action = [
          "s3:PutObject"
        ]
        Resource = "arn:aws:s3:::${var.bucket_name}/canary_sandbox/*/raw/nsrdb/*"
      },
      {
        Sid    = "DenyCanonicalS3Writes"
        Effect = "Deny"
        Action = [
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = [
          "arn:aws:s3:::${var.bucket_name}/raw/*",
          "arn:aws:s3:::${var.bucket_name}/bronze/*",
          "arn:aws:s3:::${var.bucket_name}/silver/*",
          "arn:aws:s3:::${var.bucket_name}/gold/*",
          "arn:aws:s3:::${var.bucket_name}/latest/*",
          "arn:aws:s3:::${var.bucket_name}/audit/*",
          "arn:aws:s3:::${var.bucket_name}/quarantine/*"
        ]
      },
      {
        Sid    = "DenyDynamoDBWrites"
        Effect = "Deny"
        Action = [
          "dynamodb:PutItem",
          "dynamodb:UpdateItem",
          "dynamodb:DeleteItem",
          "dynamodb:BatchWriteItem"
        ]
        Resource = "*"
      }
    ]
  })
}

# Dedicated IAM Role and Policies for Isolated NSRDB Canary Glue Job
resource "aws_iam_role" "canary_glue_role" {
  name = "${var.project_name}-glue-canary-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "canary_glue_policy" {
  name = "canary-nsrdb-glue-isolated-policy"
  role = aws_iam_role.canary_glue_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "CloudWatchLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:${var.aws_region}:${var.account_id}:log-group:/aws-glue/jobs/${var.project_name}-02_bronze_nsrdb-canary:*"
      },
      {
        Sid    = "S3ScriptAndPackageRead"
        Effect = "Allow"
        Action = [
          "s3:GetObject"
        ]
        Resource = [
          "arn:aws:s3:::${var.bucket_name}/scripts/glue/canary/*"
        ]
      },
      {
        Sid    = "S3CanarySandboxReadWrite"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = "arn:aws:s3:::${var.bucket_name}/canary_sandbox/*"
      },
      {
        Sid    = "S3ListBucketSandbox"
        Effect = "Allow"
        Action = [
          "s3:ListBucket"
        ]
        Resource = "arn:aws:s3:::${var.bucket_name}"
        Condition = {
          StringLike = {
            "s3:prefix" = [
              "canary_sandbox/*",
              "scripts/glue/canary/*"
            ]
          }
        }
      },
      {
        Sid    = "KMSDecryptAndGenerate"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey"
        ]
        Resource = var.kms_key_arn
      },
      {
        Sid    = "DenyCanonicalS3Writes"
        Effect = "Deny"
        Action = [
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = [
          "arn:aws:s3:::${var.bucket_name}/raw/*",
          "arn:aws:s3:::${var.bucket_name}/bronze/*",
          "arn:aws:s3:::${var.bucket_name}/silver/*",
          "arn:aws:s3:::${var.bucket_name}/gold/*",
          "arn:aws:s3:::${var.bucket_name}/latest/*",
          "arn:aws:s3:::${var.bucket_name}/audit/*",
          "arn:aws:s3:::${var.bucket_name}/quarantine/*"
        ]
      },
      {
        Sid    = "DenyDynamoDBAll"
        Effect = "Deny"
        Action = [
          "dynamodb:*"
        ]
        Resource = "*"
      },
      {
        Sid    = "DenyRedshiftAll"
        Effect = "Deny"
        Action = [
          "redshift:*",
          "redshift-serverless:*",
          "redshift-data:*"
        ]
        Resource = "*"
      }
    ]
  })
}
