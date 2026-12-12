"""Spark Structured Streaming job: Kafka -> validate -> dedupe -> lake + Postgres.

Two queries read the topic:
  dlq   events that fail validation, with the reason, to a Parquet dead-letter
        store (file sink: exactly-once by itself)
  main  valid events, watermarked on event time (24 h), deduplicated on
        (job_id, ts), then handed to PostgresSink per micro-batch
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StructField, StructType

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
# Must cover how far Kafka partitions drift apart in event time while catching up a
# backlog (12 h on PM100); it only bounds dedupe state, since the sink is additive.
WATERMARK = "24 hours"
MAX_W = 2_000_000  # a whole Marconi100 job can't draw more than ~2 MW

FIELDS = ["job_id", "user_id", "nodes", "ts", "node_w", "cpu_w", "mem_w"]
REQUIRED = FIELDS[:5]  # CPU and memory power are not reported by every node
SCHEMA = StructType([StructField(f, LongType()) for f in FIELDS])


def spark_session(app: str = "telemetry-stream") -> SparkSession:
    return (SparkSession.builder.appName(app)
            .master("local[4]")
            .config("spark.jars.packages", KAFKA_PACKAGE)
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def validate(raw: DataFrame) -> DataFrame:
    """Adds the parsed fields and an `error` column (null for a valid event)."""
    j = F.from_json(F.col("raw"), SCHEMA)
    missing = F.lit(False)
    for f in REQUIRED:
        missing = missing | j[f].isNull()
    bad_w = (j.node_w < 0) | (j.cpu_w < 0) | (j.mem_w < 0) | (j.node_w > MAX_W)
    # from_json gives a struct of nulls for broken JSON, so check the text itself
    error = (F.when(F.get_json_object("raw", "$").isNull(), "malformed json")
             .when(missing, "missing field")
             .when(bad_w, "power out of range")
             .when(j.nodes <= 0, "bad node count"))
    return raw.select("*", *[j[f].alias(f) for f in FIELDS], error.alias("error"))


def build(spark: SparkSession, bootstrap: str, topic: str, out: str, sink,
          available_now: bool = False, max_offsets: int = 50_000,
          watermark: str = WATERMARK) -> list:
    src = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", max_offsets)
           .load()
           .select(F.col("value").cast("string").alias("raw"), "partition", "offset",
                   F.col("timestamp").alias("kafka_ts")))
    checked = validate(src)

    def trigger(w):
        return w.trigger(availableNow=True) if available_now else w.trigger(
            processingTime="2 seconds")

    dlq = trigger(checked.where(F.col("error").isNotNull())
                  .select("raw", "error", "partition", "offset", "kafka_ts")
                  .writeStream.format("parquet")
                  .option("path", f"{out}/dlq")
                  .option("checkpointLocation", f"{out}/checkpoints/dlq")).start()

    good = (checked.where(F.col("error").isNull())
            .select(*FIELDS)
            .withColumn("event_time", F.timestamp_millis("ts"))
            .withWatermark("event_time", watermark)
            .dropDuplicatesWithinWatermark(["job_id", "ts"]))
    main = trigger(good.writeStream.foreachBatch(sink)
                   .option("checkpointLocation", f"{out}/checkpoints/main")).start()
    return [dlq, main]
