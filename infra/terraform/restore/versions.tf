terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # state는 bootstrap/이 만든 버킷에 둔다 (ADR-011).
  # 버킷 이름에 계정 ID가 들어가서 여기 쓰지 않고, init 때 backend.hcl로 넘긴다.
  backend "s3" {
    key          = "restore/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region

  # 같은 계정의 gh-archive-lakehouse 리소스와 구분하고, Budgets가 이 태그로 비용을 거른다 (CLAUDE.md §8).
  default_tags {
    tags = {
      Project   = "bluesky-stream-platform"
      Stage     = "restore"
      ManagedBy = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
}
