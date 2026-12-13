# ADR-011: AWS 기반 = us-east-1, 프로젝트별 state 버킷 + S3 네이티브 잠금, 기존 OIDC 공급자 재사용, plan 전용 CI 역할

한국어 · [English](011-aws-foundation.en.md)

- 상태: 승인 (2026-12-13, PR #3)

## 결정
- **계정·리전:** gh-archive-lakehouse와 같은 AWS 계정, `us-east-1`(Jetstream us-east 호스트와 같은 지역). 모든 리소스에 `Project = bluesky-stream-platform` 태그(provider `default_tags`).
- **state:** `infra/terraform/bootstrap/`이 이 프로젝트 전용 버킷 `bluesky-stream-tfstate-<계정 ID>`를 만든다(버전 관리, SSE-S3, 공개 차단, HTTPS 강제, `prevent_destroy`). `main/`은 S3 backend + `use_lockfile`(Terraform 1.10+ 네이티브 잠금, DynamoDB 없음).
- **GitHub OIDC:** 공급자는 계정에 하나뿐이고 gh-archive-lakehouse가 이미 만들었다. 이 프로젝트는 `data` 소스로 **읽기만** 하고, 신뢰 조건을 이 저장소의 `main` push와 `pull_request`로 좁힌 역할 `bluesky-stream-ci`만 만든다.
- **CI 권한:** CI 역할은 `terraform plan`에 필요한 읽기 권한만 갖는다. plan은 `-lock=false`. `apply`는 사람이 노트북에서 한다.
- **접속:** EC2에는 SSH 포트를 열지 않고 SSM Session Manager로만 들어간다(Phase 2).

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| gh-archive state 버킷을 같이 씀 (key만 다르게) | 버킷 하나 덜 만듦 | 한 프로젝트의 실수(정책 변경, 삭제)가 다른 프로젝트 state에 닿음 |
| 이 프로젝트에서 OIDC 공급자를 새로 만듦 | 자급자족 | 계정에 같은 URL의 공급자는 하나만 가능. 만들면 apply가 실패함 |
| 공급자를 이 state로 import | 소유권이 명확 | 두 state가 같은 리소스를 관리하게 되어 한쪽 destroy가 다른 쪽을 깨뜨림 |
| DynamoDB 잠금 | 오래된 방식, 자료 많음 | Terraform 1.10부터 S3 네이티브 잠금이 있어 테이블이 불필요 |
| CI가 apply까지 | 자동화 | 비용이 드는 명령은 사람이 실행한다는 규칙(CLAUDE.md §8) |
| 장기 액세스 키 | 설정이 쉬움 | 유출 위험. OIDC는 1시간짜리 임시 자격 |

## 근거
1. gh-archive-lakehouse에서 같은 구조(ADR-020)가 문제없이 운영됐고, 리뷰어가 이미 이해하는 방식이다.
2. 프로젝트별 버킷·역할·예산 이름에 `bluesky-stream`을 붙여 같은 계정 안에서도 경계가 분명하다.

## 대가
- OIDC 공급자를 gh-archive-lakehouse state가 소유한다. 그 프로젝트를 정리할 때 공급자를 지우면 이 프로젝트 CI도 멈춘다. 그때는 공급자를 이 state로 옮기는 ADR을 쓴다.
- Budgets 태그 필터는 Billing의 비용 할당 태그 `Project`가 활성화돼 있어야 동작한다(사람이 한 번 확인).

## 다시 검토할 조건
- gh-archive-lakehouse 리소스를 정리할 때
- AWS Organizations로 프로젝트별 계정을 나눌 때
