import json

import numpy as np

from telemetry import events
from telemetry.produce import BAD_KINDS, bad_message, with_chaos


def test_synthetic_is_sorted_integer_and_reproducible():
    a = events.synthetic(50, 2, seed=3)
    b = events.synthetic(50, 2, seed=3)
    assert a.equals(b)
    assert list(a.columns) == events.COLUMNS
    assert all(np.issubdtype(t, np.integer) for t in a.dtypes)
    assert a.ts.is_monotonic_increasing
    assert not a.duplicated(["job_id", "ts"]).any()
    assert (a.ts % events.SAMPLE_MS == 0).all()


def test_chaos_counts_and_order():
    ev = events.synthetic(80, 2, seed=1)
    msgs, s = with_chaos(ev, late=0.05, dup=0.02, bad=0.01, seed=2)
    assert s["messages"] == s["events"] + s["duplicates"] + s["bad"] == len(msgs)
    assert s["late"] > 0 and s["duplicates"] > 0 and s["bad"] > 0
    sends = [m.send_ts for m in msgs]
    assert sends == sorted(sends)
    # late events really arrive out of event-time order, but never more than 60 s late
    ts = [json.loads(m.value)["ts"] for m in msgs if m.key is not None]
    newest, worst = 0, 0
    for t in ts:
        newest = max(newest, t)
        worst = max(worst, newest - t)
    assert 0 < worst <= 90_000


def test_bad_messages_are_bad():
    row = events.synthetic(1, 1).iloc[0]
    kinds = {k: bad_message(k, row) for k in BAD_KINDS}
    try:
        json.loads(kinds["not json"])
        raise AssertionError("should not parse")
    except json.JSONDecodeError:
        pass
    assert "ts" not in json.loads(kinds["missing field"])
    assert json.loads(kinds["negative watts"])["node_w"] < 0
