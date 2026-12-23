# hpc-telemetry-streaming

Streams per-node power telemetry from an HPC cluster through Kafka and Spark
Structured Streaming into Postgres and a Parquet lake, exactly once, and checks
every number it produces against a batch recompute.

The data is a real week of the [PM100](https://doi.org/10.5281/zenodo.10127767)
dataset (Marconi100, CINECA): 10,637 jobs, 3.68 M power samples. The replay
injects late, duplicate and malformed messages on purpose, and a CI job kills
the stream with `kill -9` halfway and checks that nothing was lost or counted
twice after the restart.

![cluster power](docs/img/cluster_power.png)

## Architecture

```
 PM100 parquet ──> producer ──> Kafka topic "telemetry" (6 partitions, keyed by job)
  (or synthetic)   + late/dup/bad         │
                                          v
                        Spark Structured Streaming (checkpointed)
                          │ parse + validate
                          ├── invalid ──> dead-letter Parquet (file sink)
                          │
                          │ watermark 24 h, dropDuplicatesWithinWatermark(job_id, ts)
                          v
                    foreachBatch(batch_id)
                          ├── lake/batch=<id>/date=... (Parquet, overwrite)
                          ├── Postgres, one transaction:
                          │     cluster_power_1m, job_power_1m (additive upserts)
                          │     power_alerts, stream_progress.last_batch
                          └── Kafka topic "power-alerts" (minutes over the cap)
```

| Postgres object | What it holds |
|---|---|
| `cluster_power_1m` | energy and samples per minute for the whole cluster, `mean_w` generated |
| `job_power_1m` | the same per job and minute, plus the max node power |
| `job_energy` (view) | kWh, duration and peak power per job |
| `power_alerts` | minutes where the cluster went over the cap |
| `stream_progress` | the last micro-batch committed, per query |

## How exactly-once works here

Spark's Kafka source replays a micro-batch after a crash, so the sink has to
make a replay harmless. Each `foreachBatch` call:

1. **Lake:** writes to its own `batch=<id>` directory with `mode("overwrite")`.
   A replayed batch replaces its files instead of adding a second copy.
2. **Postgres:** in one transaction, locks the `stream_progress` row, skips
   the batch if `last_batch >= batch_id`, otherwise adds its energy and sample
   counts to the per-minute rows (`on conflict do update set energy = energy + ...`)
   and moves `last_batch` forward. Upserts are additive, so a late event that
   lands in a minute already written is still counted.
3. **Alerts:** produced to Kafka before the Postgres commit. If the produce fails the
   batch rolls back and is retried. Alerts are at-least-once, keyed by minute,
   so a consumer can dedupe.

The dead-letter queue uses Spark's own file sink, which is exactly-once only
through its `_spark_metadata` log. After a crash the directory can hold
Parquet files from a batch that never committed. `telemetry verify` reads the
log, not the directory. Counting files directly gave 39 dead letters instead
of 34 in one crash test.

## Things that went wrong on real data

**The watermark is global, not per partition.** When the stream starts behind
a backlog, Kafka partitions are read at different speeds, and event time across
them drifted apart by up to 12 h on PM100. Spark advances one watermark from
the max event time it has seen, so a 1 h watermark threw away events from the
slower partitions as "late". On a week of PM100 replayed as a backlog
(756,073 events):

| watermark | events kept | state store |
|---|---|---|
| 1 h | 607,835 (80.4%) | 15 MB |
| 6 h | 754,403 (99.8%) | — |
| 24 h | 756,073 (100%) | 19 MB |

The run time stayed at about one minute in every case, so the default is 24 h.
`--max-offsets` also bounds the skew, since it caps how far one batch reads.

**Traces are not always complete.** Some PM100 jobs have a node-power trace
but a CPU or memory trace of a different length, or none. `cpu_w` and `mem_w`
are nullable rather than dropping those jobs. Jobs are picked by whether
they were running in the window, not by when they were submitted, so the
first hours are not missing jobs that started before it.

## Results

Laptop (i7-12700H, Spark `local[4]`, single-node Kafka and Postgres), PM100
Sep 8 to 15, 2020:

| | |
|---|---|
| events | 3,682,177 from 10,637 jobs |
| messages produced | 3,722,535 (73,598 late, 36,676 duplicates, 3,682 malformed) in 8.7 s |
| stream, whole backlog | 225 s, about 16k events/s |
| output | 10,080 cluster minutes, 1,234,394 job-minutes |
| power | median 383 kW, peak 717 kW, 34 minutes over the 700 kW cap |
| verify | every minute and job-minute matches the batch recompute, the lake holds each event once, dead letters = malformed messages |

Crash tests (`scripts/e2e_crash.sh`, synthetic data, killed after 18, 25, 30
and 41 s with 4 to 14 batches committed) all verified after the restart.

## Run it

Needs Java 17, Python 3.10+ and Docker (or your own Kafka and Postgres).

```bash
docker compose up -d
pip install -e ".[dev]"
export KAFKA_BOOTSTRAP=localhost:9092
export TELEMETRY_PG=postgresql://telemetry:telemetry@localhost:5432/telemetry

telemetry make                       # synthetic; or --pm100 job_table.parquet
telemetry produce                    # --late 0.02 --dup 0.01 --bad 0.001
telemetry stream --available-now     # drop the flag to keep running
telemetry verify
telemetry plot
```

The crash test: `CRASH_AFTER=30 scripts/e2e_crash.sh --jobs 300 --hours 6`.

Tests: `TELEMETRY_TEST_PG=... pytest`. The Postgres tests are skipped without
it. CI runs ruff, the tests and the crash test against Kafka and Postgres
service containers.

## Layout

```
src/telemetry/
  events.py    PM100 or synthetic samples, one row per job and timestamp
  produce.py   chaos (late, duplicate, malformed) and the idempotent producer
  stream.py    Spark job: parse, validate, watermark, dedupe
  sink.py      foreachBatch sink: lake, Postgres transaction, alerts
  verify.py    batch recompute in DuckDB and comparison
  plot.py      cluster power figure
  cli.py       telemetry make | produce | stream | verify | reset | plot
scripts/e2e_crash.sh
```

## License

MIT
