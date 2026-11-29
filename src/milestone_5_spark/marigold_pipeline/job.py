"""The Spark job: one Structured Streaming job in place of milestone 4's three readers.

    Kafka --> decode Avro --> the contract --> event time, watermark --> drop repeats --> sums --> Postgres
                                   |
                                   +--> a message that can never be counted: the dead-letter queue

What changes from milestone 4:

    milestone 4                                  milestone 5
    the minute a message arrived (sent_time)     the minute it happened (event_time)
    one call to Postgres per transaction:        the ids seen and the sums live in Spark's state, next to
      the id, then the sums                        the key, and are checkpointed to the object store
    count each message as it arrives             micro-batches: a batch every few seconds
    a write adds one transaction                 a write sets a row to its total, once per batch

The **watermark** says how long to wait for a late event, in the event's own time: the latest
event time seen, less five minutes. An event older than that is dropped, without a word. That is
the price of a watermark, and milestone 6 keeps such events instead.

A phone whose clock is far ahead would move the watermark for everyone. So the contract has one
more rule from this milestone: an event cannot happen after it was sent. `guard_clock=False`
switches the rule off, to show what one wrong clock does.
"""

import contextlib
import os
import sys
import tempfile
import warnings
from collections.abc import Callable

import pyspark

os.environ["SPARK_HOME"] = os.path.dirname(
    pyspark.__file__
)  # use PySpark's own Spark, never another one on this machine
warnings.filterwarnings("ignore", message="PySpark does not yet fully support pandas")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.avro.functions import from_avro  # noqa: E402

from marigold_pipeline import schemas  # noqa: E402
from marigold_pipeline.config import (  # noqa: E402
    CLOCK_TOLERANCE_SECONDS,
    KAFKA,
    OBJECT_STORE,
    STORE,
    TRIGGER,
    WATERMARK,
    Space,
)
from marigold_pipeline.store import write_minutes, write_wallets  # noqa: E402

PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
        "org.apache.spark:spark-avro_2.13:4.3.0",
        "org.apache.hadoop:hadoop-aws:3.5.0",  # s3a://, for the checkpoints
    ]
)

_SESSION: SparkSession | None = None


def session() -> SparkSession:
    """One Spark on this computer, with three workers: one per partition of the topic."""
    global _SESSION
    if _SESSION is None:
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
        .appName("marigold")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config(
            "spark.sql.execution.arrow.pyspark.enabled", "false"
        )  # no pyarrow here: tables are small
        .config("spark.hadoop.fs.s3a.endpoint", OBJECT_STORE)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.access.key", "test")
        .config("spark.hadoop.fs.s3a.secret.key", "test")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def checked(
    spark: SparkSession, space: Space, guard_clock: bool = True, per_batch: int = 20000
) -> DataFrame:
    """Every message of the topic, decoded and held against the contract. `reason` is null for a good one.

    `per_batch` is the most messages one micro-batch reads: the lab makes it small, to watch the
    watermark move from batch to batch.
    """
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", space.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", per_batch)
        .load()
    )
    # Avro from the registry starts with a zero byte, then four bytes of schema id, then the values.
    header_ok = F.substring("value", 1, 1) == F.lit(bytes([0]))
    body = F.expr("substring(value, 6, length(value) - 5)")
    decoded = raw.select(
        "value", "key", "partition", "offset",
        F.when(header_ok, from_avro(body, schemas.text(2), {"mode": "PERMISSIVE"})).alias("e"),
    ).select("value", "key", "partition", "offset", "e.*")  # fmt: skip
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
    return good.withWatermark("event_ts", WATERMARK).dropDuplicatesWithinWatermark(
        ["transaction_id"]
    )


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
    return df.groupBy("wallet_id").agg(
        F.sum("change").alias("balance_cents"), F.count("*").alias("transactions")
    )


class Job:
    """The three queries of the job: money per minute, wallets, and the dead-letter queue."""

    def __init__(
        self,
        space: Space,
        guard_clock: bool = True,
        trigger: str = TRIGGER,
        on_batch: Callable | None = None,
    ):
        self.space, self.guard_clock, self.trigger, self.on_batch = (
            space,
            guard_clock,
            trigger,
            on_batch,
        )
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
        out = bad.select(
            "key", "value",
            F.array(
                F.struct(F.lit("reason").alias("key"), F.col("reason").cast("binary").alias("value")),
                F.struct(F.lit("partition").alias("key"), F.col("partition").cast("string").cast("binary").alias("value")),
                F.struct(F.lit("offset").alias("key"), F.col("offset").cast("string").cast("binary").alias("value")),
            ).alias("headers"),
        )  # fmt: skip
        out.write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option(
            "topic", self.space.dlq
        ).save()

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
            writer = (
                frame.writeStream.queryName(f"{self.space.name}_{name}")
                .outputMode(mode)
                .foreachBatch(write)
            )
            writer = writer.option("checkpointLocation", self.space.checkpoint(name)).trigger(
                processingTime=self.trigger
            )
            self.queries.append(writer.start())
        return self

    def catch_up(self) -> None:
        """Wait until every query has processed everything that is in Kafka now."""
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
