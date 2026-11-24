"""Telemetry events: one per job every 20 s, the way a node agent reports them.

Each event carries the job's whole power draw (all its nodes) plus the CPU and
memory part when known, in integer watts, so every sum downstream is exact.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

COLUMNS = ["job_id", "user_id", "nodes", "ts", "node_w", "cpu_w", "mem_w"]
SAMPLE_MS = 20_000


def synthetic(n_jobs: int = 300, hours: float = 6, seed: int = 0) -> pd.DataFrame:
    """A small cluster's worth of jobs, for tests and CI."""
    rng = np.random.default_rng(seed)
    t0 = 1_600_000_000_000 - 1_600_000_000_000 % 60_000
    span = int(hours * 3_600_000)
    parts = []
    for j in range(n_jobs):
        start = t0 + int(rng.integers(0, span)) // SAMPLE_MS * SAMPLE_MS
        n = max(1, int(rng.exponential(40 * 60_000 / SAMPLE_MS)))
        nodes = int(rng.choice([1, 1, 1, 2, 4, 8, 16]))
        per_node = rng.uniform(400, 1500)
        node_w = np.round(per_node * nodes * (1 + 0.05 * rng.standard_normal(n))).astype(np.int64)
        node_w = np.maximum(node_w, 100 * nodes)
        parts.append(pd.DataFrame({
            "job_id": 10_000 + j,
            "user_id": int(rng.integers(1, 40)),
            "nodes": nodes,
            "ts": start + SAMPLE_MS * np.arange(n, dtype=np.int64),
            "node_w": node_w,
            "cpu_w": (node_w * 0.25).astype(np.int64),
            "mem_w": (node_w * 0.05).astype(np.int64),
        }))
    return sort(pd.concat(parts, ignore_index=True))


def from_pm100(raw: Path, start: str, end: str) -> pd.DataFrame:
    """Every 20 s power sample in [start, end) from the PM100 job table
    (https://doi.org/10.5281/zenodo.10127767), including jobs that started before
    the window. CPU and memory power are missing for some jobs; they stay null."""
    lo, hi = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
    path = str(raw).replace("'", "''")
    df = duckdb.sql(f"""
        with jobs as (
            select job_id, user_id, num_nodes_alloc as nodes, epoch_ms(start_time) as t0,
                   node_power_consumption as n,
                   if(len(cpu_power_consumption) = len(node_power_consumption),
                      cpu_power_consumption, null) as c,
                   if(len(mem_power_consumption) = len(node_power_consumption),
                      mem_power_consumption, null) as m
            from read_parquet('{path}')
            where start_time < '{hi}'::timestamptz and end_time >= '{lo}'::timestamptz
        )
        select job_id, user_id, nodes, t0 + (i - 1) * {SAMPLE_MS} as ts,
               n[i] as node_w, c[i] as cpu_w, m[i] as mem_w
        from jobs, range(1, len(n) + 1) as r(i)
        where n[i] is not null
          and t0 + (i - 1) * {SAMPLE_MS} >= epoch_ms('{lo}'::timestamptz)
          and t0 + (i - 1) * {SAMPLE_MS} < epoch_ms('{hi}'::timestamptz)
    """).df()
    return sort(df.astype({c: "int64" for c in COLUMNS[:5]} | {"cpu_w": "Int64", "mem_w": "Int64"}))


def sort(df: pd.DataFrame) -> pd.DataFrame:
    return df[COLUMNS].sort_values(["ts", "job_id"], kind="stable").reset_index(drop=True)
