#!/bin/bash
# 가장 오래된 하루(20만 행)를 지우는 세 방법을 비교한다.
# 결과(TSV): 회차, 방법, 단계, 걸린 ms, WAL MB, 단계 뒤 테이블+인덱스 MB
#   PSQL="docker exec -i pg19 psql -U postgres" bash run.sh
set -euo pipefail
cd "$(dirname "$0")"
sql() { $PSQL -d "$1" -v ON_ERROR_STOP=1 -qAt -F $'\t'; }

EXPIRED="rev_time < '2026-12-02 00:00+00'"
DROP_DAY="BEGIN;
SELECT format('DROP TABLE %I;', relid::regclass) FROM pg_partition_tree('hourly')
WHERE relid::regclass::text LIKE 'hourly_20261201%' \gexec
COMMIT;"

# 파티션 테이블이면 파티션들의 합, 아니면 그 테이블의 크기
total_mb() {
  echo "SELECT round(coalesce((SELECT sum(pg_total_relation_size(relid)) FROM pg_partition_tree('$1')),
                              pg_total_relation_size('$1')) / 1048576)" | sql run
}

# 방법, 단계, 테이블, SQL
measure() {
  local before start end wal
  before=$(echo "CHECKPOINT; SELECT pg_current_wal_lsn()" | sql run)
  start=$(date +%s%N)
  echo "$4" | sql run
  end=$(date +%s%N)
  wal=$(echo "SELECT round(pg_wal_lsn_diff(pg_current_wal_lsn(), '$before') / 1048576, 1)" | sql run)
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$round" "$1" "$2" $(((end - start) / 1000000)) "$wal" "$(total_mb "$3")"
}

# 방법마다 똑같은 처음 상태에서 시작한다: 채워 둔 DB를 파일째 복사한다.
fresh() {
  echo "DROP DATABASE IF EXISTS run" | sql postgres 2>/dev/null
  echo "CREATE DATABASE run TEMPLATE filled STRATEGY file_copy" | sql postgres
}

echo "DROP DATABASE IF EXISTS filled" | sql postgres 2>/dev/null
echo "CREATE DATABASE filled" | sql postgres
sql filled < setup.sql 2>/dev/null
printf '회차\t방법\t단계\tms\tWAL_MB\t크기_MB\n'
for round in 1 2 3; do
  fresh
  printf '%s\t%s\t%s\t\t\t%s\n' "$round" "1시간 파티션" "처음" "$(total_mb hourly)"
  measure "1시간 파티션" "DROP" hourly "$DROP_DAY"
  fresh
  measure "1시간 파티션" "DELETE" hourly "DELETE FROM hourly WHERE $EXPIRED"
  measure "1시간 파티션" "DELETE 뒤 VACUUM" hourly "VACUUM hourly"
  printf '%s\t%s\t%s\t\t\t%s\n' "$round" "파티션 없음" "처음" "$(total_mb single)"
  measure "파티션 없음" "DELETE" single "DELETE FROM single WHERE $EXPIRED"
  measure "파티션 없음" "DELETE 뒤 VACUUM" single "VACUUM single"
done
