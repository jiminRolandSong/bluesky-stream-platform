#!/bin/bash
# db/migrations/의 SQL 파일을 번호 순서대로, 아직 적용하지 않은 것만 적용한다.
#   DATABASE_URL=postgresql://... bash db/migrate.sh
# 각 파일은 하나의 트랜잭션이다. 실패하면 그 파일은 통째로 되돌려지고 기록도 남지 않는다.
set -euo pipefail

: "${DATABASE_URL:?DATABASE_URL을 설정한다 (예: postgresql://app:...@host:5432/bluesky)}"
MIGRATIONS_DIR="$(dirname "$0")/migrations"

# 어떤 파일을 적용했는지 기록하는 표. 처음 한 번만 만든다.
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q -c \
  "CREATE TABLE IF NOT EXISTS schema_migrations (
     version    text        PRIMARY KEY,
     applied_at timestamptz NOT NULL DEFAULT now()
   )"

# 파일 이름이 001_, 002_ ... 로 시작하므로 이름 순 정렬이 곧 적용 순서다.
for file in "$MIGRATIONS_DIR"/*.sql; do
  version=$(basename "$file" .sql)
  applied=$(psql "$DATABASE_URL" -tAc "SELECT 1 FROM schema_migrations WHERE version = '$version'")
  if [ "$applied" = "1" ]; then
    echo "skip  $version"
    continue
  fi
  # --single-transaction: 파일 내용과 기록 INSERT를 한 트랜잭션으로 묶는다.
  # 그래서 "SQL은 적용됐는데 기록은 없음" 같은 반쯤 된 상태가 생기지 않는다.
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q --single-transaction \
    -f "$file" \
    -c "INSERT INTO schema_migrations (version) VALUES ('$version')"
  echo "apply $version"
done
