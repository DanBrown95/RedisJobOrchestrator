terraform {
  required_version = ">=1.1.8"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~>4.4.0"
    }
  }

}

provider "aws" {
  region = "us-east-1"
  default_tags {
    tags = {
      application  = "redis-job-orchestrator"
    }
  }
}

# Account and region come from the credentials Terraform runs with, so neither is hard-coded here.
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  region     = data.aws_region.current.name

  cluster_arn_prod = "arn:aws:ecs:${local.region}:${local.account_id}:cluster/${var.cluster_name_prod}"
  cluster_arn_dev = "arn:aws:ecs:${local.region}:${local.account_id}:cluster/${var.cluster_name_dev}"

  # Must match the ssm:"..." tags in config/config.go ({{.Env}} becomes *).
  ssm_parameter_names = [
    "redis/address",
    "elasticsearch/apiKey",
  ]
}
