provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "solar-fleet"
      Environment = "canary"
      ManagedBy   = "terraform-canary"
      CanaryScope = "isolated-nsrdb"
    }
  }
}
