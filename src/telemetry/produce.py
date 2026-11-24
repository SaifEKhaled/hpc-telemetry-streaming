"""Replay telemetry events into Kafka as live node agents would send them.

Messages go out in event-time order, paced by --speedup, with deliberate
trouble mixed in so the stream job has something to handle:

  late       sent up to 60 s (event time) after newer events: out of order,
             well within the stream's watermark, so they must count
  duplicate  the same event sent again up to 30 s later (agent retries)
  bad        extra messages that are not valid events: broken JSON, missing
             fields, negative watts. They must end up in the dead-letter store.

The clean events stay the ground truth: verify.py recomputes everything from
them and compares with what the stream produced.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass

import numpy as np
import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


@dataclass
class Message:
    send_ts: int  # event-time position in the replay, ms
    key: bytes | None
    value: bytes


def _int(v):
    return None if pd.isna(v) else int(v)


def encode(row) -> bytes:
    return json.dumps({
        "job_id": int(row.job_id), "user_id": int(row.user_id), "nodes": int(row.nodes),
        "ts": int(row.ts), "node_w": int(row.node_w), "cpu_w": _int(row.cpu_w),
        "mem_w": _int(row.mem_w),
    }).encode()


BAD_KINDS = ("not json", "missing field", "negative watts")


def bad_message(kind: str, row) -> bytes:
    if kind == "not json":
        return encode(row)[:-7]
    d = json.loads(encode(row))
    if kind == "missing field":
        del d["ts"]
    else:
        d["node_w"] = -abs(d["node_w"]) - 1
    return json.dumps(d).encode()


def with_chaos(events: pd.DataFrame, late: float = 0.02, dup: float = 0.01,
               bad: float = 0.001, seed: int = 0) -> tuple[list[Message], dict]:
    rng = np.random.default_rng(seed)
    n = len(events)
    send = events["ts"].to_numpy().copy()
    is_late = rng.random(n) < late
    send[is_late] += rng.integers(5_000, 60_000, is_late.sum())

    msgs = []
    for row, s in zip(events.itertuples(index=False), send, strict=True):
        msgs.append(Message(int(s), str(row.job_id).encode(), encode(row)))
    dups = np.flatnonzero(rng.random(n) < dup)
    for i in dups:
        row = events.iloc[i]
        msgs.append(Message(int(send[i] + rng.integers(1_000, 30_000)),
                            str(row.job_id).encode(), encode(row)))
    n_bad = int(round(bad * n))
    bad_rows = rng.integers(0, n, n_bad)
    for k, i in enumerate(bad_rows):
        row = events.iloc[i]
        msgs.append(Message(int(send[i]), None, bad_message(BAD_KINDS[k % 3], row)))

    msgs.sort(key=lambda m: m.send_ts)
    summary = {"events": n, "late": int(is_late.sum()), "duplicates": len(dups),
               "bad": n_bad, "messages": len(msgs)}
    return msgs, summary


def ensure_topic(bootstrap: str, topic: str, partitions: int = 6) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    fut = admin.create_topics([NewTopic(topic, partitions, 1)])[topic]
    fut.result()


def replay(msgs: list[Message], bootstrap: str, topic: str, speedup: float = 0) -> float:
    """Sends msgs, pacing them at `speedup` x real time (0 = as fast as possible).
    Returns the wall time taken."""
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,  # no duplicates from producer retries
        "linger.ms": 20,
        "compression.type": "lz4",
    })
    errors = []

    def on_delivery(err, _msg):
        if err is not None:
            errors.append(err)

    t_wall = time.monotonic()
    t_event = msgs[0].send_ts if msgs else 0
    for i, m in enumerate(msgs):
        if speedup > 0 and i % 500 == 0:
            ahead = (m.send_ts - t_event) / 1000 / speedup - (time.monotonic() - t_wall)
            if ahead > 0:
                time.sleep(ahead)
        while True:
            try:
                producer.produce(topic, m.value, m.key, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
    producer.flush()
    if errors:
        raise RuntimeError(f"{len(errors)} messages not delivered, first: {errors[0]}")
    return time.monotonic() - t_wall
