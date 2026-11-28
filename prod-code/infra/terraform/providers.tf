provider "aws" {
  region = var.aws_region
  default_tags {
    tags = merge(var.tags, {
      Project     = "solar-fleet"
      Environment = var.environment
      ManagedBy   = "terraform"
      CostCenter  = "solar-fleet"
    })
  }
}
