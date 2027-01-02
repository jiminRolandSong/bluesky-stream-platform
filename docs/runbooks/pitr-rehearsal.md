# 런북: S3 백업에서 특정 시각으로 복구하기 (리허설)

한국어 · [English](pitr-rehearsal.en.md)

운영 노드를 잃었다고 치고, 빈 서버에서 S3 백업만으로 DB를 되살린다. 운영 DB는 바꾸지 않는다. 걸린 시간(RTO)과 잃는 시간(RPO)을 재고, 되살린 데이터가 운영과 같은지 비교한다.

- 비용: 시간당 약 $0.05 (t4g.medium On-Demand, EBS 60GB, 퍼블릭 IPv4)
- 임시 서버는 백업 버킷을 읽기만 할 수 있다. 8시간 뒤에는 스스로 꺼지고 삭제된다.

## 1. 임시 서버 만들기 (PC)
```
cp infra/terraform/main/backend.hcl infra/terraform/restore/backend.hcl
terraform -chdir=infra/terraform/restore init -backend-config=backend.hcl
terraform -chdir=infra/terraform/restore plan      # 5 to add, 0 to change, 0 to destroy
terraform -chdir=infra/terraform/restore apply
```

## 2. 복구 (임시 서버)
EC2 콘솔 → `bluesky-stream-restore` → **연결** → **Session Manager**로 접속한다. 목표 시각은 UTC로, 10분보다 더 지난 시각을 고른다. 아직 S3에 올라가지 않은 WAL이 필요하면 복구가 실패한다.
```
cd /tmp && git clone --depth 1 https://github.com/jiminRolandSong/bluesky-stream-platform.git && cd bluesky-stream-platform
sudo nohup bash chaos/pitr-restore.sh 2027-01-02T03:00:00Z > /tmp/pitr.log 2>&1 &
tail -f /tmp/pitr.log
```
2027-01-02 리허설에서는 DB 준비까지 23분 29초 걸렸다([결과](../results/2027-01-02-phase5-failover-pitr.md)). 접속이 끊겨도 복구는 계속된다. 다시 접속해 `/tmp/pitr.log`를 본다. 마지막에 `cutoff`, 지문, 이어서 수집할 위치가 나온다.

## 3. 운영과 비교 (운영 노드)
2번에서 나온 `cutoff`를 넣는다. 최근 몇 시간의 파티션을 읽기만 한다.
```
curl -sfLO https://raw.githubusercontent.com/jiminRolandSong/bluesky-stream-platform/main/chaos/pitr-check.sql
primary=$(sudo k3s kubectl -n bluesky get pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=primary -o name)
sudo k3s kubectl -n bluesky exec -i "$primary" -c postgres -- psql -U postgres -d bluesky \
  -v target=2027-01-02T03:00:00Z -v "cutoff=<2번의 cutoff>" < pitr-check.sql
```
시간대별 행 수와 지문이 같으면 합격이다. 두 쪽 모두 롤업이 다른 분은 0이어야 한다. 수집 위치는 운영이 더 앞서 있는 것이 정상이다.

## 4. 지우기 (PC)
서버를 지우면 로그도 사라진다. 먼저 `/tmp/pitr.log`와 `/var/log/pitr-recovery.log`를 옮겨 둔다.
```
terraform -chdir=infra/terraform/restore destroy   # 5 to destroy
```
EC2 콘솔에서 `bluesky-stream-restore`가 `terminated`인지 본다. 8시간이 지나 서버가 먼저 삭제됐어도 destroy를 실행해 역할까지 지운다.

## 실제로 노드를 잃었을 때 다른 점
이 리허설은 DB까지만 되살린다. 실제 장애에서는 Kafka도 함께 사라지므로, 앱을 켜기 전에 두 위치를 고쳐야 한다. 이 절차는 아직 시험하지 않았다.
- **producer 커서:** 되살린 커서는 Kafka까지만 보낸 위치다. 그때 consumer가 아직 저장하지 않은 이벤트는 Kafka와 함께 사라졌다. 저장이 밀렸던 시간보다 넉넉히 앞으로 되돌린다. 겹친 이벤트는 기본 키가 걸러 낸다. 36시간이 넘으면 Jetstream에서 다시 받을 수 없다(ADR-003).
- **consumer offset:** 새 Kafka의 offset은 0부터 시작한다. `consumer_offsets`에 옛 값이 남아 있으면 맞지 않으므로 지운다.
