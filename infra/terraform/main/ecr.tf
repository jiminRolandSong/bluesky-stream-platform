# 앱 이미지 레지스트리 (ADR-014).
# GitHub Actions(배포 역할)가 push하고, 노드가 인스턴스 역할로 pull한다. 레지스트리 비밀값은 어디에도 두지 않는다.
resource "aws_ecr_repository" "app" {
  name = "bluesky-stream-app"

  # 같은 태그(커밋 SHA)를 다른 이미지로 덮어쓰지 못하게 한다. 어떤 커밋이 돌고 있는지 태그만 보고 믿을 수 있다.
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true # 기본 스캔은 무료
  }
}

# 최근 10개만 남긴다. 이미지 약 60MB × 10 = 월 $0.10 미만 (ADR-014 대가).
resource "aws_ecr_lifecycle_policy" "app" {
  repository = aws_ecr_repository.app.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep last 10 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = { type = "expire" }
    }]
  })
}
