terraform {
  # use_lockfile(S3 네이티브 잠금)이 1.10부터다. main/도 같은 기준을 쓴다 (ADR-011).
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # 이 폴더는 state 버킷 자체를 만드는 곳이라 상태 파일을 로컬에 둔다 (ADR-011).
  # terraform.tfstate는 gitignore 대상이다.
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project   = "bluesky-stream-platform"
      Stage     = "bootstrap"
      ManagedBy = "terraform"
    }
  }
}
