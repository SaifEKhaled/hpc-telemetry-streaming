import json

from telemetry.stream import validate


def raw_df(spark, values):
    return spark.createDataFrame([(v,) for v in values], "raw string")


def event(**kw):
    e = {"job_id": 1, "user_id": 2, "nodes": 1, "ts": 60_000, "node_w": 500, "cpu_w": 100,
         "mem_w": 20}
    e.update(kw)
    return json.dumps(e)


def test_validate_reasons(spark):
    rows = validate(raw_df(spark, [
        event(),
        event()[:-5],
        json.dumps({k: v for k, v in json.loads(event()).items() if k != "ts"}),
        event(node_w=-1),
        event(node_w=10**9),
        event(nodes=0),
        "not even close",
        event(cpu_w=None, mem_w=None),
    ])).select("error").collect()
    assert [r.error for r in rows] == [
        None, "malformed json", "missing field", "power out of range", "power out of range",
        "bad node count", "malformed json", None]
