data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

resource "aws_iam_role" "glue_execution_role" {
  name = "${var.project_name}-glue-execution-${var.environment}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17",
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "glue.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_execution_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}
resource "aws_iam_role_policy" "glue_s3_kms" {
  name = "glue-s3-kms"
  role = aws_iam_role.glue_execution_role.id
  policy = jsonencode({
    Version = "2012-10-17",
    Statement = concat([
      { Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"], Effect = "Allow", Resource = [var.s3_bucket_arn, "${var.s3_bucket_arn}/*"] },
      { Action = ["kms:Decrypt", "kms:GenerateDataKey"], Effect = "Allow", Resource = [var.kms_key_arn] },
      { Action = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"], Effect = "Allow", Resource = ["arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-${var.environment}*"] }
      ], var.environment != "prod" ? [{
        Sid      = "ExplicitDenyProdResources",
        Effect   = "Deny",
        Action   = ["s3:*", "kms:*", "secretsmanager:*", "dynamodb:*"],
        Resource = ["arn:aws:s3:::${var.project_name}-data-prod-*", "arn:aws:s3:::${var.project_name}-data-prod-*/*", "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-prod*", "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-prod"]
    }] : [])
  })
}

resource "aws_iam_role" "lambda_execution_role" {
  name = "${var.project_name}-lambda-execution-${var.environment}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17",
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda_execution_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}
resource "aws_iam_role_policy" "lambda_s3_dynamo" {
  name = "lambda-s3-dynamo"
  role = aws_iam_role.lambda_execution_role.id
  policy = jsonencode({
    Version = "2012-10-17",
    Statement = concat([
      { Action = ["s3:PutObject"], Effect = "Allow", Resource = ["${var.s3_bucket_arn}/raw/*"] },
      { Action = ["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:GetItem"], Effect = "Allow", Resource = ["arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-${var.environment}"] },
      { Action = ["secretsmanager:GetSecretValue"], Effect = "Allow", Resource = ["arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-${var.environment}*"] },
      { Action = ["kms:Decrypt", "kms:GenerateDataKey"], Effect = "Allow", Resource = [var.kms_key_arn] }
      ], var.environment != "prod" ? [{
        Sid      = "ExplicitDenyProdResources",
        Effect   = "Deny",
        Action   = ["s3:*", "kms:*", "secretsmanager:*", "dynamodb:*"],
        Resource = ["arn:aws:s3:::${var.project_name}-data-prod-*", "arn:aws:s3:::${var.project_name}-data-prod-*/*", "arn:aws:secretsmanager:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:secret:${var.project_name}/*-prod*", "arn:aws:dynamodb:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:table/${var.project_name}-*-prod"]
    }] : [])
  })
}

resource "aws_iam_role" "stepfunctions_role" {
  name = "${var.project_name}-stepfunctions-${var.environment}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17",
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "states.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy" "stepfunctions_policy" {
  name = "stepfunctions-policy"
  role = aws_iam_role.stepfunctions_role.id
  policy = jsonencode({
    Version = "2012-10-17",
    Statement = concat([
      { Action = ["lambda:InvokeFunction"], Effect = "Allow", Resource = ["arn:aws:lambda:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:function:${var.project_name}-*-${var.environment}"] },
      { Action = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"], Effect = "Allow", Resource = ["arn:aws:glue:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:job/${var.project_name}-*-${var.environment}"] },
      { Action = ["sns:Publish"], Effect = "Allow", Resource = ["arn:aws:sns:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:${var.project_name}-*-${var.environment}"] }
      ], var.environment != "prod" ? [{
        Sid      = "ExplicitDenyProdResources",
        Effect   = "Deny",
        Action   = ["lambda:InvokeFunction", "glue:StartJobRun", "sns:Publish"],
        Resource = ["arn:aws:lambda:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:function:${var.project_name}-*-prod*", "arn:aws:glue:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:job/${var.project_name}-*-prod*", "arn:aws:sns:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:${var.project_name}-*-prod*"]
    }] : [])
  })
}

resource "aws_iam_role" "redshift_role" {
  name = "${var.project_name}-redshift-${var.environment}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17",
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "redshift.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy" "redshift_s3_glue" {
  name = "redshift-s3-glue"
  role = aws_iam_role.redshift_role.id
  policy = jsonencode({
    Version = "2012-10-17",
    Statement = concat([
      { Action = ["s3:GetObject", "s3:ListBucket"], Effect = "Allow", Resource = [var.s3_bucket_arn, "${var.s3_bucket_arn}/gold/*"] },
      { Action = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartition", "glue:GetPartitions"], Effect = "Allow", Resource = ["*"] }
      ], var.environment != "prod" ? [{
        Sid      = "ExplicitDenyProdS3",
        Effect   = "Deny",
        Action   = ["s3:*"],
        Resource = ["arn:aws:s3:::${var.project_name}-data-prod-*", "arn:aws:s3:::${var.project_name}-data-prod-*/*"]
    }] : [])
  })
}

resource "aws_iam_role" "lakeformation_admin" {
  name = "${var.project_name}-lakeformation-admin-${var.environment}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17",
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "lakeformation.amazonaws.com" } }] # Note: Typically a user role
  })
}
