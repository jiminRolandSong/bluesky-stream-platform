#!/bin/bash
# bluesky 네임스페이스의 파드별 메모리(cgroup)와 노드 전체 사용량을 출력한다.
# Phase 1 완료 기준의 "메모리 실측" 자료. 판정하지 않고 기록만 한다 (ADR-002의 3.2GB 추정과 비교).
set -uo pipefail

NS=bluesky
printf "%-28s %10s\n" "pod" "MiB"
for pod in $(kubectl -n "$NS" get pod --field-selector=status.phase=Running -o name); do
  name=${pod#pod/}
  bytes=$(kubectl -n "$NS" exec "$name" -- sh -c \
    'cat /sys/fs/cgroup/memory.current 2> /dev/null || cat /sys/fs/cgroup/memory/memory.usage_in_bytes' \
    2> /dev/null || echo 0)
  printf "%-28s %10d\n" "$name" $((bytes / 1024 / 1024))
done
# kind 노드 = 도커 컨테이너 하나. k8s 시스템 파드와 CNPG 오퍼레이터까지 포함한 전체다.
echo "kind node (docker stats):"
docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' | grep control-plane || true
