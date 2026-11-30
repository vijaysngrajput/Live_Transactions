"""Milestone 5's Spark job, reading Kinesis instead of Kafka. Only the source changed.

    Kinesis --> decode Avro --> the contract --> event time, watermark --> drop repeats --> sums --> Postgres
                                    |
                                    +--> a message that can never be counted: the dead-letter stream

What changed from milestone 5's job.py, and nothing else:

    milestone 5, Kafka                          here, Kinesis
    format("kafka")                             format("aws-kinesis"): the awslabs connector, built
                                                from source for Spark 4 (download_jars.sh), given to
                                                Spark with spark.jars, as it is not on Maven Central
    subscribe = the topic                       kinesis.streamName = the stream
    startingOffsets = earliest                  kinesis.startingposition = TRIM_HORIZON
    maxOffsetsPerTrigger: most messages in      kinesis.maxFetchRecordsPerShard: most records per
      one micro-batch, for the whole topic        shard in one micro-batch. Not the same cap: it
                                                  counts per shard, not for the whole stream
    columns value, key, partition, offset       columns data, streamName, partitionKey, sequenceNumber,
                                                  approximateArrivalTimestamp. data is named value,
                                                  partitionKey key, so the rest of the job is
                                                  milestone 5's, line for line. No shard id column
    the dead-letter queue: a Kafka topic,       the dead-letter stream, with put_records from the
      written by Spark's Kafka sink, with the     driver: the connector's sink works only as a
      partition and offset in headers             streaming query of its own, not inside
                                                  foreachBatch ("does not support batch write").
                                                  The reason and the sequence number go inside the
                                                  message: Kinesis records have no headers

The connector needs both kinesis.region and kinesis.kinesisRegion with an endpoint of our own:
without the second, it tries to read the region out of http://localhost:4566 and stops (the spike,
4.4). It keeps its place in each shard in the checkpoint, in the object store, as Kafka offsets were.
No DynamoDB table is used.

Milestone 5's store module is copied here at the end: its tables (totals, set once per batch) are
not milestone 3's (each transaction added, with its id), which the rest of this folder uses.
"""

import contextlib
import os
import sys
import tempfile
import warnings
from collections.abc import Callable

import pyspark

os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)  # use PySpark's own Spark, never another one on this machine
warnings.filterwarnings("ignore", message="PySpark does not yet fully support pandas")

import psycopg  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.avro.functions import from_avro  # noqa: E402

from marigold_pipeline import schemas  # noqa: E402
from marigold_pipeline.config import BATCH, KEYS, KINESIS, MILESTONE_DIR, REGION, STORE, Space  # noqa: E402
from marigold_pipeline.kinesis_tools import kinesis  # noqa: E402

# As in milestone 5's config.py.
OBJECT_STORE = KINESIS  # the same emulator also serves S3, where the checkpoints are
BUCKET = "marigold-checkpoints"
WATERMARK = "5 minutes"  # how long the job waits for a late event, in the event's own time
TRIGGER = "2 seconds"  # how often the job starts a micro-batch on your computer's clock
CLOCK_TOLERANCE_SECONDS = 60  # a phone cannot send something before it happens. More than this ahead, its clock is wrong

CONNECTOR = MILESTONE_DIR / "jars" / "spark-streaming-sql-kinesis-connector_2.13-2.1.0-SNAPSHOT.jar"
PACKAGES = ",".join(
    [
        "org.apache.spark:spark-avro_2.13:4.3.0",
        "org.apache.hadoop:hadoop-aws:3.5.0",  # s3a://, for the checkpoints
    ]
)  # spark-sql-kafka is gone: nothing here talks to Kafka

_SESSION: SparkSession | None = None


def checkpoint(space: Space, query: str) -> str:
    """Where a query keeps its place in each shard and its state: in the object store, as in milestone 5."""
    return f"s3a://{BUCKET}/{space.name}/{query}"


def session() -> SparkSession:
    """One Spark on this computer, with three workers: one per shard of the stream."""
    global _SESSION
    if _SESSION is None:
        if not CONNECTOR.exists():
            raise FileNotFoundError(f"No connector jar at {CONNECTOR}. Run kinesis_swap/download_jars.sh first.")
        with _quiet_start():
            _SESSION = _build()
        _SESSION.sparkContext.setLogLevel("ERROR")
    return _SESSION


@contextlib.contextmanager
def _quiet_start():
    """Spark prints a long report of the packages it fetches as it starts. Keep it, and show it only if the start fails."""
    sys.stdout.flush()
    sys.stderr.flush()
    saved = os.dup(1), os.dup(2)
    with tempfile.TemporaryFile() as log:
        os.dup2(log.fileno(), 1)
        os.dup2(log.fileno(), 2)
        try:
            yield
        except BaseException:
            os.dup2(saved[0], 1)
            os.dup2(saved[1], 2)
            log.seek(0)
            sys.stderr.write(log.read().decode(errors="replace")[-4000:])
            raise
        finally:
            os.dup2(saved[0], 1)
            os.dup2(saved[1], 2)
            os.close(saved[0])
            os.close(saved[1])


def _build() -> SparkSession:
    return (
        SparkSession.builder.master("local[3]")
        .appName("marigold kinesis")
        .config("spark.jars", str(CONNECTOR))  # a local file: the connector is not on Maven Central
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")  # no pyarrow here: tables are small
        .config("spark.hadoop.fs.s3a.endpoint", OBJECT_STORE)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.access.key", "test")
        .config("spark.hadoop.fs.s3a.secret.key", "test")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def _kinesis_options(space: Space, stream: str) -> dict:
    """What the connector needs to find the emulator's stream: the same for reading and writing."""
    return {
        "kinesis.region": REGION,
        "kinesis.kinesisRegion": REGION,  # with an endpoint of our own, the connector needs this one too
        "kinesis.streamName": stream,
        "kinesis.endpointUrl": KINESIS,
        "kinesis.awsAccessKeyId": KEYS["aws_access_key_id"],
        "kinesis.awsSecretKey": KEYS["aws_secret_access_key"],
    }


def checked(spark: SparkSession, space: Space, guard_clock: bool = True, per_batch: int = 20000) -> DataFrame:
    """Every message of the stream, decoded and held against the contract. `reason` is null for a good one.

    `per_batch` is the most records one micro-batch reads from each shard. Milestone 5 capped the
    whole topic; the connector can only cap each shard.
    """
    raw = (
        spark.readStream.format("aws-kinesis")
        .options(**_kinesis_options(space, space.stream))
        .option("kinesis.consumerType", "GetRecords")  # polling, as milestone 3's reader does; not enhanced fan-out
        .option("kinesis.startingposition", "TRIM_HORIZON")
        .option("kinesis.maxFetchRecordsPerShard", per_batch)
        .load()
        .withColumnRenamed("data", "value")
        .withColumnRenamed("partitionKey", "key")
    )
    # Avro from the registry starts with a zero byte, then four bytes of schema id, then the values.
    header_ok = F.substring("value", 1, 1) == F.lit(bytes([0]))
    body = F.expr("substring(value, 6, length(value) - 5)")
    decoded = raw.select(
        "value", "key", "sequenceNumber",
        F.when(header_ok, from_avro(body, schemas.text(2), {"mode": "PERMISSIVE"})).alias("e"),
    ).select("value", "key", "sequenceNumber", "e.*")  # fmt: skip
    return judged(decoded, guard_clock)


def judged(e: DataFrame, guard_clock: bool = True) -> DataFrame:
    """The contract, as Spark expressions. `e` has the fields of the message; a message with no schema has them all null.

    Adds event_ts and sent_ts (the two times), cents (the amount in whole cents) and reason (null
    for a good message, else the first rule it breaks).
    """
    e = e.select(
        "*",
        F.to_timestamp("event_time").alias("event_ts"),
        F.to_timestamp("sent_time").alias("sent_ts"),
        F.regexp_replace("amount", r"\.", "").cast("long").alias("cents"),
    )
    rules = [
        (F.col("transaction_id").isNull(), "no known schema"),
        ((F.col("transaction_id") == "") | (F.col("wallet_id") == "") | F.col("event_ts").isNull() | F.col("sent_ts").isNull(),
         "contract: " + schemas.CONTRACT[0][0]),
        (~F.col("kind").isin(*schemas.KINDS), "contract: " + schemas.CONTRACT[1][0]),
        (~F.col("amount").rlike(r"^\d+\.\d{2}$") | (F.col("cents") <= 0), "contract: " + schemas.CONTRACT[2][0]),
        ((F.col("kind") == "payment") & (F.col("merchant_category") == ""), "contract: " + schemas.CONTRACT[3][0]),
    ]  # fmt: skip
    if guard_clock:  # an event cannot happen after it was sent: more than a minute ahead, and the phone's clock is wrong
        tolerance = F.expr(f"INTERVAL {CLOCK_TOLERANCE_SECONDS} SECONDS")
        too_early = F.col("event_ts") > F.col("sent_ts") + tolerance
        rules.append((too_early, "contract: " + schemas.CLOCK_RULE))
    reason = F.lit(None).cast("string")
    for broken, why in reversed(rules):  # the first rule broken is the reason
        reason = F.when(broken, F.lit(why)).otherwise(reason)
    return e.withColumn("reason", reason)


def counted(checked_df: DataFrame) -> DataFrame:
    """The good messages, in event time, with every repeat dropped inside the watermark."""
    good = checked_df.where(F.col("reason").isNull()).withColumn(
        "change", F.when(F.col("kind") == "payment", -F.col("cents")).otherwise(F.col("cents"))
    )
    return good.withWatermark("event_ts", WATERMARK).dropDuplicatesWithinWatermark(["transaction_id"])


def minutes(df: DataFrame) -> DataFrame:
    """Money per minute and category, by the minute the payment happened."""
    return (
        df.where(F.col("kind") == "payment")
        .groupBy(F.window("event_ts", "1 minute").alias("w"), "merchant_category")
        .agg(F.count("*").alias("payments"), F.sum("cents").alias("amount_cents"))
        .select(
            F.date_format("w.start", "yyyy-MM-dd'T'HH:mm").alias("minute"),
            "merchant_category",
            "payments",
            "amount_cents",
        )
    )


def wallets(df: DataFrame) -> DataFrame:
    return df.groupBy("wallet_id").agg(F.sum("change").alias("balance_cents"), F.count("*").alias("transactions"))


class Job:
    """The three queries of the job: money per minute, wallets, and the dead-letter stream."""

    def __init__(self, space: Space, guard_clock: bool = True, trigger: str = TRIGGER, on_batch: Callable | None = None):
        self.space, self.guard_clock, self.trigger, self.on_batch = space, guard_clock, trigger, on_batch
        self.queries: list = []
        self.set_aside: dict[str, int] = {}

    def _minutes(self, batch: DataFrame, batch_id: int) -> None:
        rows = [tuple(r) for r in batch.collect()]
        if self.on_batch:
            self.on_batch("minutes", batch_id, rows)
        write_minutes(STORE, self.space.schema, rows)

    def _wallets(self, batch: DataFrame, batch_id: int) -> None:
        rows = [tuple(r) for r in batch.collect()]
        if self.on_batch:
            self.on_batch("wallets", batch_id, rows)
        write_wallets(STORE, self.space.schema, rows)

    def _aside(self, batch: DataFrame, batch_id: int) -> None:
        bad = batch.where(F.col("reason").isNotNull())
        rows = bad.select("reason").collect()
        if not rows:
            return
        for r in rows:
            self.set_aside[r.reason] = self.set_aside.get(r.reason, 0) + 1
        # No headers on a Kinesis record: the reason and the place go in the message itself,
        # in the same envelope milestone 3's reader on Kinesis writes. The connector gives no
        # shard id column, so that field is empty: the sequence number alone finds the record.
        out = bad.select(
            F.col("key"),
            F.to_json(F.struct(
                F.col("reason"),
                F.lit(None).cast("string").alias("shard_id"),
                F.col("sequenceNumber").alias("sequence_number"),
                F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("set_aside_at"),
                F.base64("value").alias("data_b64"),
            )).alias("envelope"),
        ).collect()  # fmt: skip
        records = [{"Data": r.envelope.encode(), "PartitionKey": r.key or "none"} for r in out]
        for start in range(0, len(records), BATCH):  # a few messages a day: one call is enough
            kinesis().put_records(StreamName=self.space.dlq, Records=records[start : start + BATCH])

    def start(self) -> "Job":
        spark = session()
        all_messages = checked(spark, self.space, self.guard_clock)
        good = counted(all_messages)
        plans = [
            ("minutes", minutes(good), self._minutes, "update"),
            ("wallets", wallets(good), self._wallets, "update"),
            ("aside", all_messages, self._aside, "append"),
        ]
        for name, frame, write, mode in plans:
            writer = frame.writeStream.queryName(f"{self.space.name}_{name}").outputMode(mode).foreachBatch(write)
            writer = writer.option("checkpointLocation", checkpoint(self.space, name)).trigger(processingTime=self.trigger)
            self.queries.append(writer.start())
        return self

    def catch_up(self) -> None:
        """Wait until every query has processed everything that is in the stream now."""
        for q in self.queries:
            q.processAllAvailable()

    def watermark(self) -> str | None:
        """The watermark of the minutes query, as Spark reports it after its last batch."""
        progress = self.queries[0].lastProgress if self.queries else None
        return (progress or {}).get("eventTime", {}).get("watermark")

    def stop(self) -> None:
        for q in self.queries:
            q.stop()
        self.queries = []


# ---- milestone 5's store.py: the job sets each row to its total, once per batch

TABLES = """
CREATE SCHEMA IF NOT EXISTS "{schema}";
CREATE TABLE IF NOT EXISTS "{schema}".money_per_minute (
    minute            TEXT    NOT NULL,   -- 2026-11-27T12:07, the minute the payment happened
    merchant_category TEXT    NOT NULL,
    payments          INTEGER NOT NULL,
    amount_cents      BIGINT  NOT NULL,
    PRIMARY KEY (minute, merchant_category)
);
CREATE TABLE IF NOT EXISTS "{schema}".wallet_balance (
    wallet_id     TEXT    PRIMARY KEY,
    balance_cents BIGINT  NOT NULL,
    transactions  INTEGER NOT NULL
);
"""

SET_MINUTE = """
INSERT INTO "{schema}".money_per_minute (minute, merchant_category, payments, amount_cents) VALUES (%s, %s, %s, %s)
ON CONFLICT (minute, merchant_category) DO UPDATE SET payments = excluded.payments, amount_cents = excluded.amount_cents
"""
SET_WALLET = """
INSERT INTO "{schema}".wallet_balance (wallet_id, balance_cents, transactions) VALUES (%s, %s, %s)
ON CONFLICT (wallet_id) DO UPDATE SET balance_cents = excluded.balance_cents, transactions = excluded.transactions
"""


def make_tables(dsn: str, schema: str, empty: bool = False) -> None:
    with psycopg.connect(dsn, autocommit=True) as db:
        if empty:
            db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        db.execute(TABLES.format(schema=schema))


def write_minutes(dsn: str, schema: str, rows: list[tuple]) -> None:
    """Set each (minute, category) row to its total. One store transaction per batch."""
    with psycopg.connect(dsn) as db:
        db.cursor().executemany(SET_MINUTE.format(schema=schema), rows)


def write_wallets(dsn: str, schema: str, rows: list[tuple]) -> None:
    with psycopg.connect(dsn) as db:
        db.cursor().executemany(SET_WALLET.format(schema=schema), rows)
