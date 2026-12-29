"""DELETE로 생긴 빈 공간을 REPACK으로 회수하면서, 그동안 들어오는 INSERT가 얼마나 기다리는지 잰다.

run.sh가 만든 filled DB가 필요하다.
  DATABASE_URL=postgresql://postgres:test@localhost:5432/ python repack.py
"""

import os
import threading
import time

import psycopg

URL = os.environ["DATABASE_URL"]
MB = 1024 * 1024
COMMANDS = ("REPACK single", "REPACK (CONCURRENTLY) single")


def one(conn, query):
    return conn.execute(query).fetchone()[0]


def fresh():
    with psycopg.connect(URL + "postgres", autocommit=True) as conn:
        conn.execute("DROP DATABASE IF EXISTS run WITH (FORCE)")
        conn.execute("CREATE DATABASE run TEMPLATE filled STRATEGY file_copy")
    conn = psycopg.connect(URL + "run", autocommit=True)
    conn.execute("DELETE FROM single WHERE rev_time < '2026-12-02 00:00+00'")
    conn.execute("VACUUM single")
    conn.execute("CHECKPOINT")
    return conn


def writer(stop, waits):
    """10ms마다 한 행씩 넣고 걸린 시간을 모은다."""
    with psycopg.connect(URL + "run", autocommit=True) as conn:
        while not stop.is_set():
            n = len(waits)
            start = time.perf_counter()
            conn.execute(
                "INSERT INTO single VALUES (%s, %s, now(), 'did:plc:w', 'create', '{}')",
                (f"at://w/{n}", f"w{n}"),
            )
            waits.append(time.perf_counter() - start)
            time.sleep(0.01)


def sampler(stop, sizes):
    """임시 파일까지 포함한 DB 크기를 20ms마다 잰다."""
    with psycopg.connect(URL + "run", autocommit=True) as conn:
        while not stop.is_set():
            sizes.append(one(conn, "SELECT pg_database_size('run')"))
            time.sleep(0.02)


def run(command):
    conn = fresh()
    size = "SELECT pg_total_relation_size('single')"
    before, db_before = one(conn, size), one(conn, "SELECT pg_database_size('run')")
    rows = one(conn, "SELECT count(*) FROM single")
    stop, waits, sizes = threading.Event(), [], []
    threads = [
        threading.Thread(target=writer, args=(stop, waits)),
        threading.Thread(target=sampler, args=(stop, sizes)),
    ]
    for thread in threads:
        thread.start()
    time.sleep(1)
    lsn = one(conn, "SELECT pg_current_wal_lsn()::text")
    start = time.perf_counter()
    conn.execute(command)
    took = time.perf_counter() - start
    wal = one(conn, f"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '{lsn}')")
    time.sleep(0.5)
    stop.set()
    for thread in threads:
        thread.join()
    kept = one(conn, "SELECT count(*) FROM single") == rows + len(waits)
    after = one(conn, size)
    conn.close()
    return [
        f"{took:.2f}",
        f"{max(waits) * 1000:.0f}",
        f"{before / MB:.0f}",
        f"{after / MB:.0f}",
        f"{(max(sizes) - db_before) / MB:.0f}",
        f"{wal / MB:.0f}",
        "맞음" if kept else "다름",
    ]


print("회차\t명령\t걸린 초\tINSERT 최대 대기 ms\t전 MB\t후 MB\t잠깐 더 쓴 MB\tWAL MB\t행 수")
for number in (1, 2, 3):
    for command in COMMANDS:
        print(number, command, *run(command), sep="\t", flush=True)
