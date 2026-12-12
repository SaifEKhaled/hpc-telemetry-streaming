"""Check the stream's output against a batch recomputation from the clean events.

Exactly-once means: every event counted once, whatever was late, duplicated or
replayed after a crash. Energies are integer watt-seconds, so the comparison is exact.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd
import psycopg

SAMPLE_S = 20


def expected(events: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    con = duckdb.connect()
    con.execute(f"create view e as select * from read_parquet('{events}')")
    cluster = con.execute(f"""
        select ts - ts % 60000 as minute_ms, sum(node_w * {SAMPLE_S}) as energy_j,
               count(*) as samples
        from e group by 1 order by 1""").df()
    jobs = con.execute(f"""
        select job_id, ts - ts % 60000 as minute_ms, sum(node_w * {SAMPLE_S}) as energy_j,
               count(*) as samples, max(node_w) as max_node_w
        from e group by 1, 2 order by 1, 2""").df()
    return cluster, jobs


def actual(pg_url: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    with psycopg.connect(pg_url) as con:
        cluster = pd.DataFrame(con.execute("""
            select (extract(epoch from minute) * 1000)::bigint, energy_j, samples
            from cluster_power_1m order by 1""").fetchall(),
            columns=["minute_ms", "energy_j", "samples"])
        jobs = pd.DataFrame(con.execute("""
            select job_id, (extract(epoch from minute) * 1000)::bigint, energy_j, samples,
                   max_node_w
            from job_power_1m order by 1, 2""").fetchall(),
            columns=["job_id", "minute_ms", "energy_j", "samples", "max_node_w"])
    return cluster, jobs


def committed_files(sink_dir: Path) -> list[str]:
    """Files a Spark file sink has committed, from its _spark_metadata log.

    A crash can leave files of an uncommitted batch in the directory; Spark's
    own readers skip them, anything listing the directory does not.
    """
    files: set[str] = set()
    for log in (sink_dir / "_spark_metadata").iterdir():
        if log.name.startswith("."):
            continue
        for line in log.read_text().splitlines()[1:]:  # first line is the version
            entry = json.loads(line)
            path = entry["path"].removeprefix("file://")
            if entry.get("action", "add") == "add":
                files.add(path)
            else:
                files.discard(path)
    return sorted(files)


def _same(a: pd.DataFrame, b: pd.DataFrame) -> bool:
    a = a.astype("int64").reset_index(drop=True)
    b = b.astype("int64").reset_index(drop=True)
    return a.shape == b.shape and bool((a.to_numpy() == b.to_numpy()).all())


def verify(events: Path, pg_url: str, out: Path, summary: Path) -> dict:
    want_c, want_j = expected(events)
    got_c, got_j = actual(pg_url)
    s = json.loads(summary.read_text())
    con = duckdb.connect()
    lake = con.execute(f"""
        select count(*), count(distinct (job_id, ts))
        from read_parquet('{out}/lake/**/*.parquet', hive_partitioning = false)""").fetchone()
    dlq_files = committed_files(out / "dlq")
    dlq = con.execute("select count(*) from read_parquet(?)", [dlq_files]).fetchone()[0] \
        if dlq_files else 0
    checks = {
        "cluster minutes match": _same(want_c, got_c),
        "job minutes match": _same(want_j, got_j),
        "lake has every event once": lake[0] == lake[1] == s["events"],
        "dead letters = bad messages": dlq == s["bad"],
    }
    report = {"checks": checks, "events": s["events"], "lake_rows": lake[0], "dlq_rows": dlq,
              "late": s["late"], "duplicates": s["duplicates"], "bad": s["bad"],
              "minutes": len(got_c), "job_minutes": len(got_j)}
    report["ok"] = all(checks.values())
    return report
