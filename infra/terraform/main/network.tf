# 이 프로젝트 전용 네트워크 (ADR-010, ADR-011).
# 계정을 gh-archive-lakehouse와 공유하므로 기본 VPC를 쓰지 않고 따로 만든다. VPC·서브넷·IGW는 무료다.
#
# NAT 게이트웨이는 만들지 않는다(월 약 $32로 상한을 넘는다). 대신 인스턴스가 퍼블릭 IPv4를 받아
# 인터넷 게이트웨이로 직접 나간다(ADR-010 비용표의 $3.65).

# 10.42/16, 10.43/16은 k3s의 파드·서비스 대역이라 피한다.
resource "aws_vpc" "main" {
  cidr_block           = "10.20.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true # SSM 에이전트가 AWS 엔드포인트 이름을 푸는 데 필요하다

  tags = { Name = "bluesky-stream" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "bluesky-stream" }
}

# 서브넷은 하나, Spot이 가장 싼 AZ에 고정한다(ADR-010). 데이터 EBS도 같은 AZ에 있어야 붙는다.
resource "aws_subnet" "public" {
  vpc_id                  = aws_vpc.main.id
  cidr_block              = "10.20.1.0/24"
  availability_zone       = var.availability_zone
  map_public_ip_on_launch = true

  tags = { Name = "bluesky-stream-public" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = { Name = "bluesky-stream-public" }
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

# 들어오는 포트는 하나도 열지 않는다. 접속은 SSM Session Manager로만 한다(ADR-011).
# SSM 에이전트는 바깥으로 연결을 여는 쪽이라 인바운드 규칙이 필요 없다.
resource "aws_security_group" "node" {
  name        = "bluesky-stream-node"
  description = "k3s node: no inbound, all outbound"
  vpc_id      = aws_vpc.main.id

  tags = { Name = "bluesky-stream-node" }
}

# 나가는 연결: Jetstream(wss 443), 이미지 레지스트리, SSM, S3, Grafana Cloud.
# 목적지 IP가 고정돼 있지 않아 전부 허용한다.
resource "aws_vpc_security_group_egress_rule" "node_all" {
  security_group_id = aws_security_group.node.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}
