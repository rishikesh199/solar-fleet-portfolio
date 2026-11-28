data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

# ==============================================================================
# 1. Glue Execution Role (solar-fleet-prod-glue-execution-role)
# ==============================================================================
resource "aws_iam_role" "glue_role" {
  name = "${var.project_name}-prod-glue-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_prod_permissions" {
  name = "glue-prod-s3-kms-secrets"
  role = aws_iam_role.glue_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ProdS3AccessOnly"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/*"
        ]
      },
      {
        Sid    = "ProdKMSAccessOnly"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey",
          "kms:DescribeKey"
        ]
        Resource = [aws_kms_key.prod_key.arn]
      },
      {
        Sid    = "ProdGlueCloudWatchLogsKmsAccess"
        Effect = "Allow"
        Action = [
          "logs:AssociateKmsKey",
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = [
          "arn:aws:logs:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/*"
        ]
      },
      {
        Sid    = "ProdSecretsAccessOnly"
        Effect = "Allow"
        Action = [
          "secretsmanager:GetSecretValue",
          "secretsmanager:DescribeSecret"
        ]
        Resource = [
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-${var.environment}*"
        ]
      },
      {
        Sid    = "ProdRedshiftDataApiOnly"
        Effect = "Allow"
        Action = [
          "redshift-data:ExecuteStatement",
          "redshift-data:DescribeStatement",
          "redshift-data:GetStatementResult",
          "redshift-data:CancelStatement"
        ]
        Resource = ["*"]
      },
      {
        Sid    = "ProdRedshiftWorkgroupCredentials"
        Effect = "Allow"
        Action = [
          "redshift-serverless:GetCredentials"
        ]
        Resource = [
          "arn:aws:redshift-serverless:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:workgroup/*"
        ]
      },
      {
        Sid    = "ProdDynamoDBAccessOnly"
        Effect = "Allow"
        Action = [
          "dynamodb:PutItem",
          "dynamodb:GetItem",
          "dynamodb:UpdateItem",
          "dynamodb:Query"
        ]
        Resource = [
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-${var.environment}"
        ]
      },
      {
        Sid    = "ExplicitDenyDevResources"
        Effect = "Deny"
        Action = [
          "s3:*",
          "kms:*",
          "secretsmanager:*",
          "dynamodb:*"
        ]
        Resource = [
          "arn:aws:s3:::solar-fleet-data-dev-*",
          "arn:aws:s3:::solar-fleet-data-dev-*/*",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:key/6bc2eddb-4952-46fb-a184-e5e6ab17ac2d",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:alias/solar-fleet-key-dev",
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-dev*",
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-dev"
        ]
      }
    ]
  })
}

# ==============================================================================
# 2. Lambda Execution Role (solar-fleet-prod-lambda-execution-role)
# ==============================================================================
resource "aws_iam_role" "lambda_role" {
  name = "${var.project_name}-prod-lambda-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "lambda_prod_permissions" {
  name = "lambda-prod-s3-dynamo-secrets"
  role = aws_iam_role.lambda_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ProdS3RawWriteOnly"
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = ["${aws_s3_bucket.prod_bucket.arn}/raw/*"]
      },
      {
        Sid    = "ProdDynamoDBAccess"
        Effect = "Allow"
        Action = [
          "dynamodb:PutItem",
          "dynamodb:UpdateItem",
          "dynamodb:GetItem"
        ]
        Resource = [
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-${var.environment}"
        ]
      },
      {
        Sid    = "ProdSecretsAccess"
        Effect = "Allow"
        Action = ["secretsmanager:GetSecretValue"]
        Resource = [
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-${var.environment}*"
        ]
      },
      {
        Sid    = "ProdKMSAccess"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey"
        ]
        Resource = [aws_kms_key.prod_key.arn]
      },
      {
        Sid    = "ExplicitDenyDevResources"
        Effect = "Deny"
        Action = [
          "s3:*",
          "kms:*",
          "secretsmanager:*",
          "dynamodb:*"
        ]
        Resource = [
          "arn:aws:s3:::solar-fleet-data-dev-*",
          "arn:aws:s3:::solar-fleet-data-dev-*/*",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:key/6bc2eddb-4952-46fb-a184-e5e6ab17ac2d",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:alias/solar-fleet-key-dev",
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-dev*",
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-dev"
        ]
      }
    ]
  })
}

# ==============================================================================
# 3. Step Functions Role (solar-fleet-prod-stepfunctions-role)
# ==============================================================================
resource "aws_iam_role" "stepfunctions_role" {
  name = "${var.project_name}-prod-stepfunctions-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "states.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "stepfunctions_prod_permissions" {
  name = "stepfunctions-prod-orchestration"
  role = aws_iam_role.stepfunctions_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ProdLambdaInvoke"
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = ["arn:aws:lambda:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:function:${var.project_name}-*-${var.environment}"]
      },
      {
        Sid    = "ProdGlueJobControl"
        Effect = "Allow"
        Action = [
          "glue:StartJobRun",
          "glue:GetJobRun",
          "glue:GetJobRuns",
          "glue:BatchStopJobRun"
        ]
        Resource = ["arn:aws:glue:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:job/${var.project_name}-*-${var.environment}"]
      },
      {
        Sid      = "ProdSNSPublish"
        Effect   = "Allow"
        Action   = ["sns:Publish"]
        Resource = ["arn:aws:sns:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:${var.project_name}-*-${var.environment}"]
      },
      {
        Sid    = "ProdSNSKMSAccess"
        Effect = "Allow"
        Action = [
          "kms:GenerateDataKey*",
          "kms:Decrypt",
          "kms:DescribeKey"
        ]
        Resource = [aws_kms_key.prod_key.arn]
      }
    ]
  })
}

# ==============================================================================
# 4. CodeBuild Role (solar-fleet-prod-codebuild-role)
# ==============================================================================
resource "aws_iam_role" "codebuild_role" {
  name = "${var.project_name}-prod-codebuild-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "codebuild.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "codebuild_prod_permissions" {
  name = "codebuild-prod-permissions"
  role = aws_iam_role.codebuild_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ProdLogsAccess"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = [
          "arn:aws:logs:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:log-group:/aws/codebuild/${var.project_name}-*-${var.environment}*"
        ]
      },
      {
        Sid    = "ProdS3BuildsAccess"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:GetObjectVersion",
          "s3:PutObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/builds/*"
        ]
      },
      {
        Sid    = "ProdKMSAccess"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey",
          "kms:DescribeKey"
        ]
        Resource = [aws_kms_key.prod_key.arn]
      },
      {
        Sid    = "ExplicitDenyDevResources"
        Effect = "Deny"
        Action = [
          "s3:*",
          "kms:*",
          "secretsmanager:*",
          "dynamodb:*"
        ]
        Resource = [
          "arn:aws:s3:::solar-fleet-data-dev-*",
          "arn:aws:s3:::solar-fleet-data-dev-*/*",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:key/6bc2eddb-4952-46fb-a184-e5e6ab17ac2d",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:alias/solar-fleet-key-dev",
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-dev*",
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-dev"
        ]
      }
    ]
  })
}

# ==============================================================================
# 5. Production Operator Role (solar-fleet-prod-operator-role)
# ==============================================================================
resource "aws_iam_role" "operator_role" {
  name = "${var.project_name}-prod-operator-role"

  lifecycle {
    precondition {
      condition     = length(var.trusted_operator_principal_arns) > 0
      error_message = "Refusing to create/update PROD operator role without explicit trusted_operator_principal_arns (account-root fallback removed)."
    }
  }

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowTrustedOperatorPrincipals"
        Effect = "Allow"
        Principal = {
          AWS = var.trusted_operator_principal_arns
        }
        Action = "sts:AssumeRole"
      },
      {
        Sid       = "DenyRootUserAssumeRole"
        Effect    = "Deny"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "aws:PrincipalType" = "Root"
          }
        }
      },
      {
        Sid       = "DenyPlatformWorkloadRoles"
        Effect    = "Deny"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          ArnLike = {
            "aws:PrincipalArn" = [
              "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.project_name}-*",
              "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/aws-service-role/*"
            ]
          }
        }
      },
      {
        Sid       = "DenyDirectIAMUsersWithoutMFA"
        Effect    = "Deny"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "aws:PrincipalType" = "User"
          }
          BoolIfExists = {
            "aws:MultiFactorAuthPresent" = "false"
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "operator_prod_permissions" {
  name = "operator-prod-operations"
  role = aws_iam_role.operator_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ProdDataLakeFullAccess"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/*"
        ]
      },
      {
        Sid    = "ProdPipelineExecution"
        Effect = "Allow"
        Action = [
          "states:StartExecution",
          "states:StopExecution",
          "states:DescribeExecution",
          "states:GetExecutionHistory",
          "glue:StartJobRun",
          "glue:GetJobRun",
          "glue:GetJobRuns",
          "glue:BatchStopJobRun"
        ]
        Resource = [
          aws_sfn_state_machine.pipeline.arn,
          "arn:aws:glue:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:job/${var.project_name}-*-${var.environment}"
        ]
      },
      {
        Sid    = "ProdMonitoringAccess"
        Effect = "Allow"
        Action = [
          "cloudwatch:GetMetricData",
          "cloudwatch:ListMetrics",
          "logs:FilterLogEvents",
          "logs:GetLogEvents"
        ]
        Resource = ["*"]
      },
      {
        Sid    = "ProdKMSOperations"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey",
          "kms:DescribeKey"
        ]
        Resource = [aws_kms_key.prod_key.arn]
      },
      {
        Sid    = "ExplicitDenyDevResources"
        Effect = "Deny"
        Action = [
          "s3:*",
          "kms:*",
          "secretsmanager:*",
          "dynamodb:*"
        ]
        Resource = [
          "arn:aws:s3:::solar-fleet-data-dev-*",
          "arn:aws:s3:::solar-fleet-data-dev-*/*",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:key/6bc2eddb-4952-46fb-a184-e5e6ab17ac2d",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:alias/solar-fleet-key-dev",
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-dev*",
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-dev"
        ]
      }
    ]
  })
}

# ==============================================================================
# 6. Production Read-Only Role (solar-fleet-prod-readonly-role)
# ==============================================================================
resource "aws_iam_role" "readonly_role" {
  name = "${var.project_name}-prod-readonly-role"

  lifecycle {
    precondition {
      condition     = length(var.trusted_readonly_principal_arns) > 0
      error_message = "Refusing to create/update PROD read-only role without explicit trusted_readonly_principal_arns (account-root fallback removed)."
    }
  }

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowTrustedReadOnlyPrincipals"
        Effect = "Allow"
        Principal = {
          AWS = var.trusted_readonly_principal_arns
        }
        Action = "sts:AssumeRole"
      },
      {
        Sid       = "DenyRootUserAssumeRole"
        Effect    = "Deny"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "aws:PrincipalType" = "Root"
          }
        }
      },
      {
        Sid       = "DenyPlatformWorkloadRoles"
        Effect    = "Deny"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          ArnLike = {
            "aws:PrincipalArn" = [
              "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.project_name}-*",
              "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/aws-service-role/*"
            ]
          }
        }
      },
      {
        Sid       = "DenyDirectIAMUsersWithoutMFA"
        Effect    = "Deny"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "aws:PrincipalType" = "User"
          }
          BoolIfExists = {
            "aws:MultiFactorAuthPresent" = "false"
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "readonly_prod_permissions" {
  name = "readonly-prod-analytics"
  role = aws_iam_role.readonly_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ProdS3ReadAccess"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/gold/*",
          "${aws_s3_bucket.prod_bucket.arn}/silver/*",
          "${aws_s3_bucket.prod_bucket.arn}/lineage/*"
        ]
      },
      {
        Sid    = "ProdGlueCatalogRead"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetPartition",
          "glue:GetPartitions"
        ]
        Resource = ["*"]
      },
      {
        Sid    = "ProdKMSDecryptOnly"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:DescribeKey"
        ]
        Resource = [aws_kms_key.prod_key.arn]
      },
      {
        Sid    = "ProdCloudWatchRead"
        Effect = "Allow"
        Action = [
          "cloudwatch:GetMetricData",
          "cloudwatch:ListMetrics",
          "cloudwatch:GetDashboard",
          "logs:FilterLogEvents"
        ]
        Resource = ["*"]
      },
      {
        Sid    = "ExplicitDenyDevResources"
        Effect = "Deny"
        Action = [
          "s3:*",
          "kms:*",
          "secretsmanager:*",
          "dynamodb:*"
        ]
        Resource = [
          "arn:aws:s3:::solar-fleet-data-dev-*",
          "arn:aws:s3:::solar-fleet-data-dev-*/*",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:key/6bc2eddb-4952-46fb-a184-e5e6ab17ac2d",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:alias/solar-fleet-key-dev",
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-dev*",
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-dev"
        ]
      }
    ]
  })
}

# ==============================================================================
# 7. Redshift S3 Access Role (solar-fleet-redshift-prod)
# ==============================================================================
resource "aws_iam_role" "redshift_role" {
  name = "${var.project_name}-redshift-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "redshift.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "redshift_prod_permissions" {
  name = "redshift-prod-s3-kms"
  role = aws_iam_role.redshift_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ProdS3ReadGold"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.prod_bucket.arn,
          "${aws_s3_bucket.prod_bucket.arn}/gold/*"
        ]
      },
      {
        Sid    = "ProdKMSDecryptOnly"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:DescribeKey"
        ]
        Resource = [aws_kms_key.prod_key.arn]
      },
      {
        Sid    = "ExplicitDenyDevResources"
        Effect = "Deny"
        Action = [
          "s3:*",
          "kms:*",
          "secretsmanager:*",
          "dynamodb:*"
        ]
        Resource = [
          "arn:aws:s3:::solar-fleet-data-dev-*",
          "arn:aws:s3:::solar-fleet-data-dev-*/*",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:key/6bc2eddb-4952-46fb-a184-e5e6ab17ac2d",
          "arn:aws:kms:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:alias/solar-fleet-key-dev",
          "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-dev*",
          "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-dev"
        ]
      }
    ]
  })
}

# ==============================================================================
# 8. EventBridge Step Functions Invocation Role (solar-fleet-prod-eventbridge-role)
# ==============================================================================
resource "aws_iam_role" "eventbridge_role" {
  name = "${var.project_name}-prod-eventbridge-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "eventbridge_prod_permissions" {
  name = "eventbridge-prod-stepfunctions-trigger"
  role = aws_iam_role.eventbridge_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "StartStepFunctionsExecution"
      Effect   = "Allow"
      Action   = ["states:StartExecution"]
      Resource = [aws_sfn_state_machine.pipeline.arn]
    }]
  })
}
