#!/usr/bin/env bash
# End to end with a crash: produce and stream at the same time, kill -9 the
# stream partway, restart it from its checkpoint, then check every number
# against a batch recompute.
#   KAFKA_BOOTSTRAP=... TELEMETRY_PG=... scripts/e2e_crash.sh [make options]
set -euo pipefail
cd "$(dirname "$0")/.."

topic="telemetry-e2e-$(date +%s)"
out=state/e2e
events=data/e2e.parquet
telemetry reset --out "$out"
mkdir -p "$out"
telemetry make --out "$events" "$@"

telemetry produce --events "$events" --topic "$topic" --speedup "${SPEEDUP:-600}" &
producer=$!
# own process group, so the kill takes the Spark JVM down with it
setsid telemetry stream --topic "$topic" --out "$out" > "$out/stream.log" 2>&1 &
stream=$!

sleep "${CRASH_AFTER:-30}"
kill -9 -- "-$stream"
echo "killed the stream after ${CRASH_AFTER:-30} s"
python - <<'PY'
import os, psycopg
with psycopg.connect(os.environ["TELEMETRY_PG"]) as con:
    print("committed before the crash:",
          con.execute("select last_batch + 1 from stream_progress").fetchone(), "batches,",
          con.execute("select sum(samples) from cluster_power_1m").fetchone()[0], "events")
PY

wait "$producer"
telemetry stream --topic "$topic" --out "$out" --available-now > "$out/restart.log" 2>&1
telemetry verify --events "$events" --out "$out"
