"""`telemetry <step>`: make events, produce them to Kafka, stream, verify, plot."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="telemetry")
    sub = ap.add_subparsers(dest="cmd", required=True)
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    pg = os.environ.get("TELEMETRY_PG", "postgresql://telemetry:telemetry@localhost:5432/telemetry")

    p = sub.add_parser("make", help="write the events to replay")
    p.add_argument("--out", type=Path, default=Path("data/events.parquet"))
    p.add_argument("--pm100", type=Path, help="PM100 job_table.parquet (else synthetic)")
    p.add_argument("--from", dest="start", default="2020-09-08")
    p.add_argument("--to", dest="end", default="2020-09-15")
    p.add_argument("--jobs", type=int, default=300, help="synthetic: number of jobs")
    p.add_argument("--hours", type=float, default=6, help="synthetic: time span")

    p = sub.add_parser("produce", help="replay events into Kafka, with chaos")
    p.add_argument("--events", type=Path, default=Path("data/events.parquet"))
    p.add_argument("--topic", default="telemetry")
    p.add_argument("--speedup", type=float, default=0, help="x real time; 0 = no pacing")
    p.add_argument("--late", type=float, default=0.02)
    p.add_argument("--dup", type=float, default=0.01)
    p.add_argument("--bad", type=float, default=0.001)
    p.add_argument("--seed", type=int, default=0)

    p = sub.add_parser("stream", help="run the Spark job")
    p.add_argument("--topic", default="telemetry")
    p.add_argument("--out", default="state")
    p.add_argument("--cap-kw", type=float, default=700)
    p.add_argument("--watermark", default="24 hours",
                   help="how late an event may be (event time) and still count")
    p.add_argument("--max-offsets", type=int, default=50_000, help="per micro-batch")
    p.add_argument("--available-now", action="store_true",
                   help="process what is in the topic, then stop")

    p = sub.add_parser("verify", help="compare the stream's output with a batch recompute")
    p.add_argument("--events", type=Path, default=Path("data/events.parquet"))
    p.add_argument("--out", type=Path, default=Path("state"))

    p = sub.add_parser("reset", help="drop the Postgres tables and the stream's state")
    p.add_argument("--out", type=Path, default=Path("state"))

    p = sub.add_parser("plot", help="cluster power per minute and alerts, from Postgres")
    p.add_argument("--out", type=Path, default=Path("docs/img/cluster_power.png"))

    a = ap.parse_args(argv)
    summary = Path(getattr(a, "events", Path("data/events.parquet"))).with_suffix(".chaos.json")

    if a.cmd == "make":
        from . import events

        df = events.from_pm100(a.pm100, a.start, a.end) if a.pm100 else events.synthetic(
            a.jobs, a.hours)
        a.out.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(a.out, index=False)
        print(f"{len(df)} events from {df.job_id.nunique()} jobs -> {a.out}")
    elif a.cmd == "produce":
        import pandas as pd

        from .produce import ensure_topic, replay, with_chaos

        msgs, s = with_chaos(pd.read_parquet(a.events), a.late, a.dup, a.bad, a.seed)
        summary.write_text(json.dumps(s, indent=2))
        ensure_topic(bootstrap, a.topic)
        secs = replay(msgs, bootstrap, a.topic, a.speedup)
        print(f"{s['messages']} messages in {secs:.1f} s ({s['messages'] / secs:.0f}/s): "
              f"{s['events']} events, {s['late']} late, {s['duplicates']} duplicates, "
              f"{s['bad']} bad")
    elif a.cmd == "stream":
        from confluent_kafka import Producer

        from .produce import ensure_topic
        from .sink import PostgresSink, init_db
        from .stream import build, spark_session

        init_db(pg)
        ensure_topic(bootstrap, a.topic)
        ensure_topic(bootstrap, "power-alerts", 1)
        spark = spark_session()
        spark.sparkContext.setLogLevel("WARN")
        sink = PostgresSink(pg, f"{a.out}/lake", a.cap_kw * 1000,
                            alerts_producer=Producer({"bootstrap.servers": bootstrap}))
        queries = build(spark, bootstrap, a.topic, a.out, sink, a.available_now,
                        a.max_offsets, a.watermark)
        for q in queries:
            q.awaitTermination()
    elif a.cmd == "verify":
        from .verify import verify

        r = verify(a.events, pg, a.out, summary)
        print(json.dumps(r, indent=2))
        return 0 if r["ok"] else 1
    elif a.cmd == "reset":
        import shutil

        import psycopg

        with psycopg.connect(pg, autocommit=True) as con:
            con.execute("drop view if exists job_energy; drop table if exists cluster_power_1m, "
                        "job_power_1m, power_alerts, stream_progress")
        shutil.rmtree(a.out, ignore_errors=True)
    elif a.cmd == "plot":
        from .plot import plot

        plot(pg, a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
