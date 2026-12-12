"""Exactly-once sink for the stream's micro-batches.

Spark guarantees that after a crash a micro-batch is re-run with the same
input, but a sink can still see the same batch twice (crash after writing,
before the checkpoint commit). So each batch:

  1. overwrites its own directory in the lake (a re-run replaces it);
  2. adds its aggregates to Postgres in ONE transaction that also records the
     batch id, and skips any batch id already recorded.

Aggregates are additive (energy and sample counts per minute), so late events
simply add to their minute whichever batch they arrive in.
"""

from __future__ import annotations

import json

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SAMPLE_S = 20

DDL = """
create table if not exists cluster_power_1m (
    minute      timestamptz primary key,
    energy_j    bigint not null,
    samples     bigint not null,
    mean_w      double precision generated always as (energy_j / 60.0) stored
);
create table if not exists job_power_1m (
    job_id      bigint not null,
    minute      timestamptz not null,
    user_id     bigint not null,
    nodes       int not null,
    energy_j    bigint not null,
    samples     bigint not null,
    max_node_w  bigint not null,
    primary key (job_id, minute)
);
create table if not exists power_alerts (
    minute      timestamptz primary key,
    mean_w      double precision not null,
    cap_w       double precision not null,
    raised_at   timestamptz not null default now()
);
create table if not exists stream_progress (
    query       text primary key,
    last_batch  bigint not null
);
create or replace view job_energy as
select job_id, user_id, nodes, min(minute) as first_minute, max(minute) as last_minute,
       sum(energy_j) / 3.6e6 as energy_kwh, sum(samples) as samples, max(max_node_w) as peak_w
from job_power_1m group by job_id, user_id, nodes;
"""


def init_db(pg_url: str) -> None:
    with psycopg.connect(pg_url, autocommit=True) as con:
        con.execute(DDL)


class PostgresSink:
    def __init__(self, pg_url: str, lake: str, cap_w: float, query: str = "main",
                 alerts_producer=None, alerts_topic: str = "power-alerts"):
        self.pg_url = pg_url
        self.lake = lake
        self.cap_w = cap_w
        self.query = query
        self.alerts_producer = alerts_producer
        self.alerts_topic = alerts_topic

    def __call__(self, df: DataFrame, batch_id: int) -> None:
        df = df.persist()
        try:
            self._write(df, batch_id)
        finally:
            df.unpersist()

    def _write(self, df: DataFrame, batch_id: int) -> None:
        (df.withColumn("date", F.to_date("event_time"))
           .drop("event_time")
           .write.mode("overwrite")
           .partitionBy("date")
           .parquet(f"{self.lake}/batch={batch_id:08d}"))

        minute = (F.col("ts") - F.col("ts") % 60_000).alias("minute_ms")
        cluster = (df.groupBy(minute)
                   .agg(F.sum(F.col("node_w") * SAMPLE_S).alias("energy_j"),
                        F.count("*").alias("samples"))
                   .collect())
        jobs = (df.groupBy("job_id", minute)
                .agg(F.first("user_id").alias("user_id"), F.first("nodes").alias("nodes"),
                     F.sum(F.col("node_w") * SAMPLE_S).alias("energy_j"),
                     F.count("*").alias("samples"), F.max("node_w").alias("max_node_w"))
                .collect())
        self.apply(batch_id, cluster, jobs)

    def apply(self, batch_id: int, cluster: list, jobs: list) -> bool:
        """Returns False if this batch was already applied."""
        with psycopg.connect(self.pg_url) as con, con.cursor() as cur:
            cur.execute("insert into stream_progress values (%s, -1) on conflict do nothing",
                        (self.query,))
            cur.execute("select last_batch from stream_progress where query = %s for update",
                        (self.query,))
            if cur.fetchone()[0] >= batch_id:
                return False
            cur.executemany("""
                insert into cluster_power_1m (minute, energy_j, samples)
                values (to_timestamp(%s / 1000.0), %s, %s)
                on conflict (minute) do update set
                    energy_j = cluster_power_1m.energy_j + excluded.energy_j,
                    samples = cluster_power_1m.samples + excluded.samples
            """, [(r.minute_ms, r.energy_j, r.samples) for r in cluster])
            cur.executemany("""
                insert into job_power_1m
                values (%s, to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s)
                on conflict (job_id, minute) do update set
                    energy_j = job_power_1m.energy_j + excluded.energy_j,
                    samples = job_power_1m.samples + excluded.samples,
                    max_node_w = greatest(job_power_1m.max_node_w, excluded.max_node_w)
            """, [(r.job_id, r.minute_ms, r.user_id, r.nodes, r.energy_j, r.samples,
                   r.max_node_w) for r in jobs])
            # a minute can cross the cap in any batch that adds to it
            cur.execute("""
                insert into power_alerts (minute, mean_w, cap_w)
                select minute, mean_w, %s from cluster_power_1m
                where minute = any(%s) and mean_w > %s
                on conflict (minute) do update set mean_w = excluded.mean_w
                returning minute, mean_w
            """, (self.cap_w, [_ts(r.minute_ms) for r in cluster], self.cap_w))
            alerts = cur.fetchall()
            cur.execute("update stream_progress set last_batch = %s where query = %s",
                        (batch_id, self.query))
            if alerts and self.alerts_producer is not None:
                # before the commit: a failure here rolls the batch back (at-least-once
                # to Kafka, keyed by minute so consumers can dedupe)
                for m, w in alerts:
                    self.alerts_producer.produce(self.alerts_topic, json.dumps(
                        {"minute": m.isoformat(), "mean_w": w, "cap_w": self.cap_w}).encode(),
                        m.isoformat().encode())
                self.alerts_producer.flush()
        return True


def _ts(ms: int):
    import datetime as dt
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc)
