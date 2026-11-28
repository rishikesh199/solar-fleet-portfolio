# ==============================================================================
# GitHub Actions OpenID Connect (OIDC) Identity Provider & Deployment Role
# Eliminates static AWS Access Keys in GitHub Secrets by using short-lived STS tokens.
# ==============================================================================

variable "enable_github_oidc" {
  description = "Enable GitHub Actions OIDC role for continuous deployment (keep false until github_repository is verified)"
  type        = bool
  default     = false
}

variable "create_oidc_provider" {
  description = "Create AWS IAM OIDC provider for GitHub Actions when not yet registered in AWS account"
  type        = bool
  default     = true
}

variable "github_repository" {
  description = "Verified GitHub repository in strict 'owner/repo' format (never wildcard; null until repository is configured)"
  type        = string
  default     = null

  validation {
    condition = (
      var.github_repository == null ||
      (
        can(regex("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", var.github_repository)) &&
        !can(regex("\\*", var.github_repository))
      )
    )
    error_message = "github_repository must be null or strictly match 'owner/repo' with no wildcards."
  }
}

variable "github_allowed_branch" {
  description = "Allowed GitHub branch ref for OIDC role assumption"
  type        = string
  default     = "main"
}

variable "github_allowed_environment" {
  description = "Allowed GitHub Actions deployment environment for OIDC role assumption"
  type        = string
  default     = "production"
}

variable "allow_branch_ref_oidc" {
  description = "Opt-in flag to allow non-environment branch ref sub claims (keep false to require environment approvals)"
  type        = bool
  default     = false
}

# 1. AWS IAM OIDC Provider for GitHub Actions (create if absent in account)
resource "aws_iam_openid_connect_provider" "github" {
  count           = (var.enable_github_oidc && var.create_oidc_provider) ? 1 : 0
  url             = "https://token.actions.githubusercontent.com"
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = ["6938fd4d98bab03faadb97b34396831e3780aea1", "1c58a3a8518e8759bf075b76b750d4f2df264fcd"]
}

data "aws_iam_openid_connect_provider" "github_existing" {
  count = (var.enable_github_oidc && !var.create_oidc_provider) ? 1 : 0
  url   = "https://token.actions.githubusercontent.com"
}

locals {
  github_oidc_provider_arn = var.enable_github_oidc ? (
    var.create_oidc_provider
    ? aws_iam_openid_connect_provider.github[0].arn
    : data.aws_iam_openid_connect_provider.github_existing[0].arn
  ) : ""

  github_allowed_subs = var.github_repository != null ? concat(
    ["repo:${var.github_repository}:environment:${var.github_allowed_environment}"],
    var.allow_branch_ref_oidc ? ["repo:${var.github_repository}:ref:refs/heads/${var.github_allowed_branch}"] : []
  ) : []
}

# 2. IAM Role Assumed by GitHub Actions Runners
resource "aws_iam_role" "github_oidc_deployer" {
  count = var.enable_github_oidc ? 1 : 0
  name  = "${var.project_name}-github-oidc-${var.environment}-role"

  lifecycle {
    precondition {
      condition     = var.github_repository != null && !can(regex("\\*", var.github_repository))
      error_message = "Refusing to create OIDC deployer role without a concrete non-wildcard github_repository ('owner/repo')."
    }
  }

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Federated = local.github_oidc_provider_arn
        }
        Action = "sts:AssumeRoleWithWebIdentity"
        Condition = {
          StringEquals = {
            "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
            "token.actions.githubusercontent.com:sub" = local.github_allowed_subs
          }
        }
      }
    ]
  })
}

# 3. Scoped Least-Privilege Deployment Policy for CD
resource "aws_iam_policy" "github_oidc_deployer_policy" {
  count = var.enable_github_oidc ? 1 : 0
  name  = "${var.project_name}-github-oidc-policy-${var.environment}"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "S3BucketDiscoveryForCD"
        Effect   = "Allow"
        Action   = ["s3:ListAllMyBuckets"]
        Resource = ["*"]
      },
      {
        Sid    = "S3ScriptsDeployment"
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          var.s3_bucket_arn,
          "${var.s3_bucket_arn}/scripts/*"
        ]
      },
      {
        Sid    = "KMSDecryptAndGenerateKey"
        Effect = "Allow"
        Action = [
          "kms:Encrypt",
          "kms:Decrypt",
          "kms:GenerateDataKey",
          "kms:DescribeKey"
        ]
        Resource = [var.kms_key_arn]
      },
      {
        Sid    = "LambdaCodeDeployment"
        Effect = "Allow"
        Action = [
          "lambda:UpdateFunctionCode",
          "lambda:GetFunction",
          "lambda:GetFunctionConfiguration",
          "lambda:ListFunctions",
          "lambda:InvokeFunction"
        ]
        Resource = [
          "arn:aws:lambda:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:function:${var.project_name}-*-${var.environment}"
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "github_oidc_deployer_attach" {
  count      = var.enable_github_oidc ? 1 : 0
  role       = aws_iam_role.github_oidc_deployer[0].name
  policy_arn = aws_iam_policy.github_oidc_deployer_policy[0].arn
}
