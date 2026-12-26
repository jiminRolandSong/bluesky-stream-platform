# ADR-014: 앱 배포 = GitHub Actions가 OIDC 배포 역할로 SSM 명령을 보내 k3s에 적용, 이미지는 ECR

한국어 · [English](014-deploy-actions-ssm-ecr.en.md)

- 상태: 승인 (2026-12-20, Jimin 채팅 결정. 이 PR 머지로 확정)

## 결정
- **이미지 빌드:** `main` push마다 GitHub 호스팅 arm64 러너(`ubuntu-24.04-arm`, 2026-01부터 private 저장소 지원)에서 이미지를 빌드한다. 노드가 Graviton(arm64)이라 QEMU 에뮬레이션 없이 같은 아키텍처로 빌드한다.
- **레지스트리:** 같은 계정의 ECR 저장소 `bluesky-stream-app`. 태그는 git 커밋 SHA, 태그 덮어쓰기 금지(immutable). 수명주기 규칙으로 최근 10개만 남긴다.
- **노드의 이미지 pull:** 인스턴스 역할에 이 저장소 읽기 권한만 준다. k3s의 kubelet 이미지 자격 증명 공급자 기능에 `ecr-credential-provider`(Kubernetes cloud-provider-aws 프로젝트)를 연결해, kubelet이 pull할 때마다 인스턴스 역할로 임시 토큰을 받는다. 클러스터에 저장하는 레지스트리 비밀값은 없다.
- **배포 역할:** 새 IAM 역할 `bluesky-stream-deploy`. GitHub OIDC로만 빌릴 수 있고, 신뢰 조건은 이 저장소의 `main` 브랜치(push·수동 실행)뿐이다. PR에서는 빌릴 수 없다. 권한은 (1) `bluesky-stream-app` 저장소에 이미지 push, (2) 배포 묶음 버킷에 쓰기, (3) `Project=bluesky-stream-platform` 태그가 붙은 인스턴스에만 이 프로젝트의 SSM 문서로 명령 실행, (4) 명령 결과 조회.
- **배포 흐름:** 워크플로가 배포 묶음(tar: `deploy/k8s` 매니페스트, `db/migrations`, 노드에서 돌 배포 스크립트, 이미지 태그 = 커밋 SHA)을 만들어 S3 배포 버킷 `bluesky-stream-deploy-<계정 ID>`에 올린다. 그다음 Terraform이 만든 SSM 문서를 실행해, 노드의 SSM 에이전트가 그 묶음을 인스턴스 역할로 내려받고 배포 스크립트가 Phase 1 CI와 같은 순서(오퍼레이터 → Kafka·PostgreSQL → 마이그레이션 → producer·consumer, 단계마다 `rollout status`/`wait`)로 `k3s kubectl apply`한다. 워크플로는 명령 결과를 받아 실패하면 실패로 끝난다.
- **오퍼레이터:** CloudNativePG 오퍼레이터와 Barman Cloud 플러그인은 k3s에 내장된 HelmChart 리소스(YAML)로 같은 흐름에 태운다. 노드에 helm CLI를 따로 설치하지 않는다.
- **바뀌지 않는 것:** ADR-011의 CI 역할(`bluesky-stream-ci`)은 여전히 plan 읽기 전용이고, Terraform apply는 여전히 사람이 한다. 이 역할은 앱 매니페스트만 바꾼다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| **A. Actions → OIDC 배포 역할 → SSM 명령** | 클러스터 추가 메모리 0. 장기 비밀값 없음. 완료 기준 "OIDC 배포"를 그대로 채움 | 채택 |
| B. 클러스터 안 Flux(GitOps) | 저장소와 클러스터 상태가 자동으로 맞춰짐. 업계에서 흔한 방식 | 4GB 노드에 컨트롤러 약 150MB 추가(Phase 1 실측 노드 약 1.55GiB). private 저장소라 읽기용 deploy key를 클러스터에 둬야 함 |
| C. Argo CD | UI로 상태를 볼 수 있음 | B보다 무거움(수백 MB), 대시보드 앱은 범위 밖(CLAUDE.md §1) |
| D. 사람이 스크립트로 배포 | 가장 단순 | 완료 기준 "OIDC 배포"를 채우지 못함 |
| ghcr.io 이미지 | GitHub와 한곳에서 관리 | private 패키지를 클러스터에서 받으려면 개인 액세스 토큰을 장기 보관해야 함. ghcr.io는 IPv6가 없어 ADR-010의 IPv6 대안도 막힘 |
| SSH로 접속해 배포 | 익숙함 | ADR-011이 인바운드 포트를 열지 않기로 함 |

## 근거
1. **메모리.** 노드 4GB에 Kafka, PostgreSQL 2개, OTel Collector가 함께 산다. 배포 도구가 상주하지 않는 방식이 가장 여유를 남긴다.
2. **비밀값 없음.** GitHub → AWS는 OIDC 1시간 임시 자격, 노드 → ECR·S3는 인스턴스 역할 임시 자격이다. 저장소·클러스터 어디에도 장기 토큰이 없다.
3. **설명 가능성.** 배포가 "묶음 업로드 → 내려받기 → 순서대로 apply·대기"하는 셸 스크립트 하나라 리뷰어가 한 줄씩 따라갈 수 있다.

## 대가
- 배포 역할이 노드에서 SSM 명령(root 권한 셸)을 실행할 수 있다. 신뢰 조건을 `main` 브랜치로만 좁히고, 실행할 수 있는 문서를 이 프로젝트의 SSM 문서 하나로 제한해 범위를 줄인다.
- apply는 지워진 리소스를 자동으로 지우지 않는다(prune 없음). 리소스를 없앨 때는 삭제 명령을 PR에 적는다.
- 배포 로그가 SSM 명령 결과로 남아 `kubectl` 출력보다 한 단계 멀다.
- ECR 저장 비용(이미지 약 60MB × 10개, 월 $0.10 미만).

## 다시 검토할 조건
- 노드가 2대 이상이 되거나, 노드 메모리 여유가 1GB 이상으로 커질 때(Flux 재검토)
- 배포가 한 주에 여러 번 실패해 SSM 경유 디버깅이 병목이 될 때

## 정정
- **2026-12-26 (Jimin 결정):** 근거 2의 "클러스터 어디에도 장기 토큰이 없다"에 예외 하나를 둔다. Grafana Cloud는 토큰 없이 지표를 받지 않으므로, OTel Collector가 쓰는 토큰을 노드의 Kubernetes Secret `grafana-otlp`에 보관한다.
  - 토큰 권한은 `metrics:write` 하나다. 새어 나가도 Grafana 데이터를 읽거나 AWS에 접근할 수 없다. 가짜 지표를 보낼 수는 있다.
  - 사람이 노드에서 직접 넣는다. 저장소, GitHub Secrets, 배포 묶음에는 넣지 않는다. 넣는 법과 교체는 [런북](../runbooks/grafana-token.md)을 따른다.
  - 대가: 노드 관리자 권한이 있으면 토큰을 읽을 수 있고, 데이터 디스크를 새로 만들면 다시 넣어야 한다.
  - AWS Parameter Store는 원본을 AWS가 보관하지만, 노드 권한과 가져오는 코드가 더 필요하고 결국 클러스터에도 사본이 생겨 고르지 않았다. 토큰이 둘 이상으로 늘면 다시 검토한다.
