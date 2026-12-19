# ADR-013: Kafka 배포 = 공식 `apache/kafka` 이미지를 StatefulSet으로 직접 띄운다 (오퍼레이터 없음)

한국어 · [English](013-kafka-on-k8s-official-image.en.md)

- 상태: 승인 (2026-12-19, Jimin 채팅 결정. 이 PR 머지로 확정)

## 결정
- **이미지:** Apache Kafka 공식 JVM 이미지 `apache/kafka:4.4.0`(2026-10-22 출시, amd64·arm64). 태그를 패치 버전까지 고정한다.
- **실행 단위:** StatefulSet 1개, replica 1. KRaft **결합 모드**(`process.roles=broker,controller`, `node.id=1`)로 한 프로세스가 브로커와 컨트롤러를 겸한다.
- **저장소:** PVC 1개(5Gi). 운영(k3s)은 데이터 EBS 위 로컬 경로 프로비저너, CI(kind)는 kind 기본 StorageClass.
- **메모리:** 힙 `-Xms512m -Xmx512m`, 컨테이너 요청·상한 1Gi. ADR-002의 Kafka 배분(1.0GB)과 같다. Phase 1에서 실측한다.
- **리스너:** 클러스터 안에서만 쓰는 평문 리스너 2개. 클라이언트용 `9092`, 컨트롤러용 `9093`. 외부 노출(Service NodePort·Ingress)은 하지 않는다.
- **브로커 설정:** `auto.create.topics.enable=false`, `default.replication.factor=1`, `min.insync.replicas=1`, `offsets.topic.replication.factor=1`, `transaction.state.log.replication.factor=1`.
- **디스크 동기화(내구성):** 두 토픽에 `flush.messages=1`을 건다. 브로커가 메시지를 디스크에 fsync한 뒤에 ack한다(아래 근거 3).
- **토픽 생성:** 매니페스트의 K8s Job이 `kafka-topics.sh --create --if-not-exists`로 ADR-006의 두 토픽을 만들고, `kafka-configs.sh --alter`로 보존·동기화 설정을 매번 다시 적용한다. 여러 번 돌려도 결과가 같다.
- **같은 매니페스트를 CI(kind)와 운영(k3s)에 쓴다.** 차이는 StorageClass 이름처럼 환경에 묶인 값만 둔다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| A. Strimzi 오퍼레이터 | K8s 위 Kafka의 업계 표준(CNCF). 토픽을 `KafkaTopic` YAML로 관리, 순서 있는 롤링 업그레이드 | 오퍼레이터와 토픽 오퍼레이터가 JVM이라 메모리 약 0.4~0.6GB 추가(4GB 노드에서 ADR-002 추정 3.2GB가 3.7GB 근처로). 실제 Kafka 설정이 오퍼레이터 안에 숨어 한 줄씩 설명하기 어려움. 최신 1.3.0이 Kafka 4.3.x까지만 지원(4.4 미지원) |
| **B. 공식 이미지 직접 (StatefulSet)** | Kafka 자체 메모리만 씀. 설정이 전부 YAML에 보임. 최신 Kafka 4.4 바로 사용. KRaft 저장소 포맷·리스너 같은 내부 동작을 직접 다룸 | 채택 |
| C. Bitnami Helm 차트 | 설정 항목이 많고 예시가 많음 | 2025년 Bitnami 카탈로그 변경으로 버전 고정 무료 이미지를 계속 쓸 수 없음 |
| D. `apache/kafka-native` (GraalVM) | 시작이 빠르고 메모리가 작음 | 공식 문서가 "실험적, 운영용 아님"으로 명시 |
| E. Redpanda | JVM 없이 가벼움 | ADR-012에서 Apache Kafka로 결정. 메모리가 모자랄 때만 다시 비교 |

## 근거
1. **메모리.** 4GB 노드에 k3s, Kafka, CNPG, PostgreSQL 2개, OTel Collector가 함께 산다. 오퍼레이터 JVM을 하나 더 띄울 여유가 가장 적은 곳이 여기다.
2. **설명 가능성.** CLAUDE.md §1은 리뷰어가 코드를 한 줄씩 설명할 수 있어야 한다고 정한다. B는 Kafka에 들어가는 설정이 매니페스트에 그대로 있다. "오퍼레이터를 운영하는 경험"은 CloudNativePG에서 이미 얻으므로 겹치지 않는다.
3. **fsync 뒤 ack.** 복제 계수가 1이라 ack된 메시지의 사본은 브로커 디스크 하나뿐이다. Kafka 기본값은 OS 페이지 캐시에 쓰고 바로 ack하므로, 노드가 갑자기 꺼지면 ack된 메시지가 사라질 수 있다. producer 커서는 ack 뒤에 전진하므로(ADR-007) 그런 메시지는 Jetstream에서도 다시 받지 않아 **조용한 유실**이 된다. `flush.messages=1`이면 ack 전에 디스크에 기록되어 불변 규칙 2(다음 단계가 확실히 받은 뒤에만 전진)가 지켜진다. 게시물 이벤트는 초당 수십 건이라 fsync 비용은 감당할 수 있다고 보고, Phase 7 부하 테스트에서 실측한다.
4. **토픽 Job의 멱등성.** 불변 규칙 1은 DB 쓰기 규칙이지만, 배포도 같은 원칙을 따른다. `--if-not-exists`만으로는 이미 있는 토픽의 설정이 바뀌지 않으므로 `--alter`를 매번 실행해 선언한 설정으로 맞춘다.

## 대가
- **업그레이드는 손으로 한다.** 이미지 태그를 바꾸면 브로커가 1대라 수 분간 멈춘다. producer는 버퍼가 차면 Jetstream 수신을 멈추고(ADR-007) 커서로 이어 받으므로 유실은 없다. KRaft `metadata.version` 올리기(`kafka-features.sh upgrade`)도 손으로 하며 런북에 적는다.
- **인증·암호화가 없다.** 평문 리스너이고 클러스터 밖에 노출하지 않는 것으로 막는다. 노드가 하나이고 다른 워크로드가 없다는 전제다.
- **fsync 비용.** 처리량이 낮아질 수 있다. 부하 테스트에서 상한이 수집 속도에 가까우면 다시 검토한다.
- **Strimzi 경험이 이력에 남지 않는다.** 대신 KRaft와 브로커 설정을 직접 다룬 경험이 남는다.

## 다시 검토할 조건
- 노드를 2대 이상으로 늘려 브로커를 여러 대 둘 때 (Strimzi 재검토)
- Kafka 업그레이드·설정 변경이 잦아 손 작업이 사고 원인이 될 때
- Phase 1 실측에서 Kafka 메모리가 1GB를 넘을 때 (ADR-012의 Redpanda 재비교와 함께)
- `flush.messages=1` 때문에 처리량 상한이 평소 수집 속도의 3배 아래로 떨어질 때
