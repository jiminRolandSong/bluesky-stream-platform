"""인덱스 후보마다 조회 시간, 크기, 저장 비용을 잰다. 한 번에 인덱스 하나만 더한다.

DATABASE_URL=postgresql://postgres:test@localhost:5432/ python run.py
"""

import os
import statistics

import psycopg

URL = os.environ["DATABASE_URL"]
INDEXES = {
    "없음": None,
    "B-tree (rev_time)": "CREATE INDEX extra ON posts (rev_time)",
    "BRIN (rev_time)": "CREATE INDEX extra ON posts USING brin (rev_time)"
    " WITH (pages_per_range = 32)",
    "B-tree (did, rev_time)": "CREATE INDEX extra ON posts (did, rev_time)",
    "GIN (hashtags)": "CREATE INDEX extra ON posts USING gin (hashtags)",
}
HOUR = "rev_time >= '2026-12-01 05:00+00' AND rev_time < '2026-12-01 06:00+00'"
QUERIES = {
    "1시간 인기 해시태그": f"SELECT tag, count(*) FROM posts, unnest(hashtags) tag WHERE {HOUR}"
    " GROUP BY tag ORDER BY 2 DESC LIMIT 10",
    "1시간 언어별 글 수": f"SELECT lang, count(*) FROM posts, unnest(langs) lang WHERE {HOUR}"
    " GROUP BY lang",
    "5분 글 수": "SELECT count(*) FROM posts"
    " WHERE rev_time >= '2026-12-01 05:30+00' AND rev_time < '2026-12-01 05:35+00'",
    "계정의 최근 글 50개 (did)": "SELECT uri, record FROM posts WHERE did = '{did}'"
    " ORDER BY rev_time DESC LIMIT 50",
    "계정의 최근 글 50개 (uri 범위)": "SELECT uri, record FROM posts"
    " WHERE uri >= 'at://{did}/' AND uri < 'at://{did}0' ORDER BY rev_time DESC LIMIT 50",
    "해시태그 하나의 글": "SELECT uri, record FROM posts WHERE hashtags @> ARRAY['tag5000']",
}


def explain_ms(conn, query):
    """준비 시간까지 더한 시간. 5번 중 가운데 값."""
    times = []
    for _ in range(5):
        plan = conn.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {query}").fetchone()[0][0]
        times.append(plan["Planning Time"] + plan["Execution Time"])
    return statistics.median(times)


def load_cost(conn):
    """마지막 1시간(10만 행)을 비우고 다시 넣는 시간과 WAL."""
    conn.execute("TRUNCATE posts_11")
    conn.execute("CHECKPOINT")
    lsn = conn.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    conn.execute("SET synchronous_commit = off")
    start = conn.execute("SELECT clock_timestamp()").fetchone()[0]
    conn.execute("CALL load_batches(1100000, 1199999)")
    seconds = (conn.execute("SELECT clock_timestamp()").fetchone()[0] - start).total_seconds()
    wal = conn.execute("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), %s)", (lsn,)).fetchone()[0]
    return seconds, wal / 1024 / 1024


def main():
    with psycopg.connect(URL + "idx", autocommit=True) as conn:
        conn.execute("SET timezone = 'UTC'")
        conn.execute("SET jit = off")
        did = conn.execute(
            "SELECT did FROM src GROUP BY did ORDER BY abs(count(*) - 100), did LIMIT 1"
        ).fetchone()[0]
        for name, create in INDEXES.items():
            conn.execute("DROP INDEX IF EXISTS extra")
            if create:
                conn.execute(create)
            for query_name, query in QUERIES.items():
                ms = explain_ms(conn, query.format(did=did))
                print(name, query_name, f"{ms:.1f} ms", sep="\t", flush=True)
            size = conn.execute(
                "SELECT coalesce(sum(pg_relation_size(relid)), 0) FROM pg_partition_tree('extra')"
                if create
                else "SELECT 0"
            ).fetchone()[0]
            print(name, "인덱스 크기", f"{float(size) / 1024 / 1024:.1f} MB", sep="\t")
            for _ in range(3):
                seconds, wal = load_cost(conn)
                print(
                    name, "10만 행 저장", f"{seconds:.2f} s, WAL {wal:.0f} MB", sep="\t", flush=True
                )
        conn.execute("DROP INDEX IF EXISTS extra")


main()
