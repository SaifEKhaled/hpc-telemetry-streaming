"""Needs Postgres: TELEMETRY_TEST_PG=postgresql://... (CI provides one)."""

import os
from types import SimpleNamespace as Row

import psycopg
import pytest

from telemetry.sink import PostgresSink, init_db

PG = os.environ.get("TELEMETRY_TEST_PG")
pytestmark = pytest.mark.skipif(not PG, reason="set TELEMETRY_TEST_PG")


@pytest.fixture
def sink():
    with psycopg.connect(PG, autocommit=True) as con:
        con.execute("drop view if exists job_energy; drop table if exists cluster_power_1m, "
                    "job_power_1m, power_alerts, stream_progress")
    init_db(PG)
    return PostgresSink(PG, lake="unused", cap_w=1000, query="test")


def cluster(minute_ms, energy_j, samples):
    return Row(minute_ms=minute_ms, energy_j=energy_j, samples=samples)


def job(job_id, minute_ms, energy_j, samples, max_node_w):
    return Row(job_id=job_id, minute_ms=minute_ms, user_id=1, nodes=2, energy_j=energy_j,
               samples=samples, max_node_w=max_node_w)


def rows(sql):
    with psycopg.connect(PG) as con:
        return con.execute(sql).fetchall()


def test_replayed_batch_is_applied_once(sink):
    batch = ([cluster(0, 30_000, 3)], [job(7, 0, 30_000, 3, 600)])
    assert sink.apply(0, *batch)
    assert not sink.apply(0, *batch)  # the same batch after a crash
    assert rows("select energy_j, samples from cluster_power_1m") == [(30_000, 3)]
    assert rows("select energy_j, max_node_w from job_power_1m") == [(30_000, 600)]


def test_late_data_adds_to_its_minute_and_raises_one_alert(sink):
    assert sink.apply(0, [cluster(0, 40_000, 2)], [job(7, 0, 40_000, 2, 1000)])
    assert rows("select count(*) from power_alerts") == [(0,)]  # 667 W < 1000 W
    assert sink.apply(1, [cluster(0, 30_000, 1)], [job(7, 0, 30_000, 1, 1500)])
    assert rows("select energy_j, samples from cluster_power_1m") == [(70_000, 3)]
    assert rows("select max_node_w from job_power_1m") == [(1500,)]
    assert rows("select count(*) from power_alerts") == [(1,)]  # 1167 W > 1000 W
    assert sink.apply(2, [cluster(0, 6_000, 1)], [job(7, 0, 6_000, 1, 300)])
    assert rows("select count(*), round(max(mean_w)) from power_alerts") == [(1, 1267)]
