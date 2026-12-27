terraform {
  required_version = ">= 1.10"

  required_providers {
    grafana = {
      source  = "grafana/grafana"
      version = "~> 5.3"
    }
  }

  # main/과 같은 버킷, 다른 key. AWS 리소스와 따로 두어 Grafana 토큰 없이도 main/을 다룰 수 있다.
  backend "s3" {
    key          = "grafana/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }
}

# 주소와 토큰은 환경 변수 GRAFANA_URL, GRAFANA_AUTH로만 받는다. 토큰은 state에도 남지 않는다.
provider "grafana" {}
