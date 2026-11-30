"""Milestones 5 and 6 on Kinesis: the Spark job and the Flink job, with only their source swapped.

    uv run python -m marigold_pipeline engines spark
    uv run python -m marigold_pipeline engines flink

Each sends the fixed stream in Avro, as milestones 5 and 6 send it, to a stream of three shards
that is never split. Then it runs the job, and holds the dashboard against the answer key. The
numbers go into results.json, under "engines". The rest of the file is kept.

Why never split: on this emulator, both engines go wrong once a shard is split or merged (the
spike, docs/spike_emulator.md). Flink reads the closed shards again every ten seconds, so it
counts the same records again and again (row 8b). Spark 4's connector reads 24 of 40 records,
then stops with a StackOverflowError (row 9c). Milestone 3's reader on Kinesis does follow a
split: that is the split-a-shard drill.

Spark runs on this computer and needs memory: `engines spark` stops ClickHouse and Grafana while
it runs, and starts them again after. Flink runs in its cluster: docker compose --profile m6 up -d
"""

import json
import subprocess
import sys
import time
from datetime import date

import boto3
import psycopg

from compare import tables
from compare.compare import compare
from generator import play as stream
from marigold_pipeline import kinesis_tools
from marigold_pipeline.config import (
    KEYS,
    KINESIS,
    MILESTONE_DIR,
    PROJECT_DIR,
    REGION,
    SHARDS,
    STORE,
    Space,
)
from marigold_pipeline.sender import Sender

RESULTS = MILESTONE_DIR / "results.json"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
SPACES = {"spark": Space("k_spark"), "flink": Space("k_flink")}
TRANSACTIONS = len(stream.in_order())  # every transaction of the stream, counted once
CHUNK_MINUTES = 5  # milestone 5's play: five minutes of the stream's clock, then the job catches up
SPEED = 30  # milestone 6's play: the stream at thirty times real speed, ninety minutes in about three
MAKE_ROOM = ("marigold-clickhouse", "marigold-dashboard")  # not needed by either job: stopped while Spark runs
BUCKET = "marigold-checkpoints"


def _fresh(where: Space) -> None:
    """An empty stream of three shards, an empty dead-letter stream, no checkpoints."""
    kinesis_tools.reset(where)
    forget_checkpoints(where)


def forget_checkpoints(where: Space) -> None:
    """Delete the space's checkpoints in the object store: Spark's and Flink's."""
    s3 = boto3.client("s3", endpoint_url=KINESIS, region_name=REGION, **KEYS)
    if BUCKET not in [b["Name"] for b in s3.list_buckets().get("Buckets", [])]:
        s3.create_bucket(Bucket=BUCKET)
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=where.name + "/"):
        for found in page.get("Contents", []):
            s3.delete_object(Bucket=BUCKET, Key=found["Key"])


def _docker(*words: str) -> str:
    return subprocess.run(["docker", *words], capture_output=True, text=True, timeout=120).stdout.strip()


def _chunk(moment) -> str:
    return f"{moment.hour:02d}:{moment.minute // CHUNK_MINUTES * CHUNK_MINUTES:02d}"


def _kafka_side(milestone: int) -> dict:
    """What the same job counted on Kafka: the scorecard's rows for that milestone."""
    if not SCORECARD.exists():
        return {}
    rows = json.loads(SCORECARD.read_text())["rows"]
    return {r["name"]: r["value"] for r in rows if r["milestone"] == milestone and r["factor"] == "correct" and r["name"] in ("lost", "doubled", "wrong_minute")}


def _row(where: Space, result: dict, set_aside: int, in_dlq: int, seconds: float, **more) -> dict:
    return {
        "lost": result["lost"],
        "doubled": result["doubled"],
        "wrong_minute": result["wrong_minute"],
        "set_aside": set_aside,
        "in_dead_letter_stream": in_dlq,
        "equal_to_the_answer_key": result["equal"],
        # each wallet that differs from the answer key: transactions on the dashboard less those in the key
        "wallets_that_differ": {r["wallet_id"]: r["dashboard"]["transactions"] - r["key"]["transactions"] for r in result["wallet_balance"]["rows"]},
        "seconds": round(seconds, 1),
        "space": where.name,
        "shards": SHARDS,
        "split": False,
        "date": date.today().isoformat(),
        **more,
    }


# ---- Spark


def run_spark(where: Space = SPACES["spark"], say=lambda *a: None, extras: tuple[str, ...] = ("resend",)) -> dict:
    """Milestone 5's play, quiet day, on Kinesis: five minutes of the stream at a time, then the job catches up."""
    from marigold_pipeline import spark_job

    began = time.monotonic()
    _fresh(where)
    spark_job.make_tables(STORE, where.schema, empty=True)
    messages = stream.stream(extras)
    sender = Sender(where, fmt="avro")
    job = spark_job.Job(where, trigger="0 seconds").start()
    say(f"Spark is running, {time.monotonic() - began:.1f} s after the start")
    watermarks, minute, sent = [], None, 0
    for message in messages:
        now = _chunk(message.sent_time)
        if now != minute and minute is not None:
            sender.flush()
            job.catch_up()
            watermarks.append((minute, job.watermark()))
            say(f"{minute}: {sent} sent, watermark {job.watermark()}")
        minute = now
        sender.send(message)
        sent += 1
    sender.flush()
    job.catch_up()
    watermarks.append((minute, job.watermark()))
    batches = sum(1 for _ in job.queries[0].recentProgress)
    set_aside = dict(job.set_aside)
    job.stop()
    result = compare(tables.read_postgres(STORE, where.schema))
    return _row(
        where, result, sum(set_aside.values()), len(kinesis_tools.dead_letters(where)), time.monotonic() - began,
        sent=sender.sent, set_aside_reasons=set_aside, last_watermark=watermarks[-1][1], batches_seen=batches,
    )  # fmt: skip


# ---- Flink: milestone 6's tables, made here as milestone 6's store.py makes them

FLINK_TABLES = """
CREATE SCHEMA IF NOT EXISTS "{schema}";
CREATE TABLE IF NOT EXISTS "{schema}".money_per_minute (
    minute            TEXT    NOT NULL,
    merchant_category TEXT    NOT NULL,
    payments          INTEGER NOT NULL,
    amount_cents      BIGINT  NOT NULL,
    closed_at_ms      BIGINT,
    PRIMARY KEY (minute, merchant_category)
);
CREATE TABLE IF NOT EXISTS "{schema}".wallet_balance (
    wallet_id     TEXT    PRIMARY KEY,
    balance_cents BIGINT  NOT NULL,
    transactions  INTEGER NOT NULL,
    lowest_cents  BIGINT  NOT NULL
);
CREATE TABLE IF NOT EXISTS "{schema}".late_events (transaction_id TEXT PRIMARY KEY, what TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS "{schema}".corrected_clocks (transaction_id TEXT PRIMARY KEY, what TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS "{schema}".counted_at (transaction_id TEXT PRIMARY KEY, at_ms BIGINT NOT NULL);
"""


def _flink_tables(schema: str) -> None:
    with psycopg.connect(STORE, autocommit=True) as db:
        db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        db.execute(FLINK_TABLES.format(schema=schema))


def _counted(schema: str) -> int:
    with psycopg.connect(STORE) as db:
        return int(db.execute(f'SELECT coalesce(sum(transactions), 0) FROM "{schema}".wallet_balance').fetchone()[0])


def _recorded(schema: str, table: str) -> list[str]:
    with psycopg.connect(STORE) as db:
        return [t for (t,) in db.execute(f'SELECT transaction_id FROM "{schema}".{table} ORDER BY 1').fetchall()]


def _settle(where: Space, expected: int, seconds: float = 90) -> None:
    """Wait until the store has counted `expected` transactions, or nothing has changed for a while."""
    deadline, last, still = time.monotonic() + seconds, -1, time.monotonic()
    while time.monotonic() < deadline:
        now = _counted(where.schema)
        if now >= expected:
            return
        if now != last:
            last, still = now, time.monotonic()
        elif time.monotonic() - still > 15:
            return
        time.sleep(0.3)


def run_flink(where: Space = SPACES["flink"], say=lambda *a: None, extras: tuple[str, ...] = ("resend",)) -> dict:
    """Milestone 6's play, quiet day, on Kinesis: the stream at thirty times real speed into the running job."""
    from marigold_pipeline import flink
    from marigold_pipeline.flink import HOLD_SECONDS, IDLE_MINUTES

    began = time.monotonic()
    flink.cancel_all(f"marigold {where.name}")
    _fresh(where)
    _flink_tables(where.schema)
    options = ["--idle-seconds", f"{IDLE_MINUTES * 60 / SPEED:.3f}", "--hold-seconds", f"{HOLD_SECONDS / SPEED:.3f}"]
    job = flink.start(where, *options)
    say(f"job {job} running, {time.monotonic() - began:.1f} s after the start")
    try:
        messages = stream.stream(extras)
        sender = Sender(where, fmt="avro", linger=0.0)  # one call per message, as Kafka's producer sent at once
        sending, first = time.monotonic(), messages[0].sent_time
        for n, message in enumerate(messages):
            due = (message.sent_time - first).total_seconds() / SPEED
            time.sleep(max(0.0, due - (time.monotonic() - sending)))
            sender.send(message)
            if n % 300 == 0:
                say(f"{message.sent_time:%H:%M}: {sender.sent} sent, {_counted(where.schema)} counted")
        sender.flush()
        sent_in = time.monotonic() - sending
        time.sleep(HOLD_SECONDS / SPEED + 1)  # a payment still waiting for a top-up is counted when its timer fires
        _settle(where, TRANSACTIONS)
        time.sleep(2)  # the dead-letter sink sends in small batches: give it a moment
        checkpoints, restarts = flink.checkpoints(job), flink.restarts(job)
    finally:
        flink.cancel(job)
    result = compare(tables.read_postgres(STORE, where.schema))
    in_dlq = len(kinesis_tools.dead_letters(where))
    return _row(
        where, result, in_dlq, in_dlq, time.monotonic() - began,
        sent=sender.sent, sending_seconds=round(sent_in, 1), checkpoints=checkpoints, restarts=restarts,
        late=_recorded(where.schema, "late_events"), corrected=_recorded(where.schema, "corrected_clocks"),
    )  # fmt: skip


# ---- what each engine's row says, besides its numbers

LABELS = {"spark": "Milestone 5's Spark job", "flink": "Milestone 6's Flink job"}
MILESTONE = {"spark": 5, "flink": 6}
SWAPPED = {
    "spark": [
        'format("kafka") became format("aws-kinesis"): the awslabs connector 2.1.0-SNAPSHOT, built from source at commit 3383b8d for Spark 4, given to Spark with spark.jars. There is no released jar for Spark 4.',
        "The columns data and partitionKey are renamed value and key, so the rest of the job is milestone 5's, line for line.",
        "startingOffsets earliest became kinesis.startingposition TRIM_HORIZON. The connector also needs kinesis.kinesisRegion with an endpoint of our own.",
        "The dead-letter queue is a Kinesis stream. The connector's sink works only as a streaming query of its own, not inside foreachBatch, so the few dead letters are put with put_records from the driver. A Kinesis record has no headers, so the reason and the sequence number go inside the message; the connector gives no shard id column.",
    ],
    "flink": [
        "KafkaSource became a Kinesis table in the Table API, turned into a DataStream of the same bytes. PyFlink 2.3 has no Python wrapper for the new KinesisStreamsSource; its Kinesis module wraps only the old FlinkKinesisConsumer, which the 2.x connector no longer has.",
        "The connector jar (flink-sql-connector-aws-kinesis-streams 6.0.1-2.0) is added by the job itself (env.add_jars), from this folder, which the two Flink containers mount read-only. The cluster's image is not rebuilt. Passed only as -Dpipeline.jars, the Table API could not find the connector.",
        "The dead-letter KafkaSink became a second Kinesis table, written by the same job.",
        "Everything after the source is milestone 6's code, unchanged.",
    ],
}
NOT_CARRIED = {
    "spark": [
        "maxOffsetsPerTrigger, the most messages in one micro-batch, has no exact twin. The connector's nearest option, kinesis.maxFetchRecordsPerShard, caps each shard, not the whole batch. It is set to milestone 5's number, which caps nothing on this stream; it was not tried as a real cap.",
        "The quiet-partition drill and the freshness measurement were not run: both read Kafka's partitions and offsets.",
        "A split or merged stream: Spark 4 with this connector read 24 of 40 records, then stopped with a StackOverflowError (the spike, row 9c). Spark 3.5.9 with the released connector 1.4.2 read all 40.",
    ],
    "flink": [
        "A watermark per partition became a watermark per source task. The connector hands shards to tasks by a hash of the shard id, so with three shards one task can get two and another none.",
        "The Kafka source's uid is gone. A savepoint taken on Kafka cannot be restored here; savepoints on Kinesis were not tried.",
        "The quiet-partition, payment-before-its-top-up, savepoint and kill-the-taskmanager drills were not run. Seen while this was built: when a task failed, the connector refused to take its shards back (\"Partial recovery is not supported\"), so Flink restarted the whole job, not one task.",
        "The job ships this whole folder to its Python workers (-pyfs), the connector jars too: shipping only the code folder left the workers unable to import it.",
        "A split or merged stream: Flink read the closed shards again every ten seconds, 56 rows for 40 records and growing, because the emulator ignores the ListShards filter (the spike, rows 4b and 8b).",
    ],
}


def describe(engine: str, row: dict | None, error: str | None = None) -> dict:
    """The engine's whole entry in results.json: its numbers, Kafka's, and what was swapped."""
    kafka = _kafka_side(MILESTONE[engine])
    entry = {"id": engine, "label": LABELS[engine], "milestone": MILESTONE[engine], "kinesis": row, "kafka": kafka,
             "swapped": SWAPPED[engine], "not_carried": NOT_CARRIED[engine]}  # fmt: skip
    if row is None:
        entry["note"] = f"Did not run to the end: {error}"
        return entry
    same = all(row[k] == v for k, v in kafka.items()) if kafka else None
    entry["same_as_kafka"] = same
    entry["note"] = (
        f"On a stream of {row['shards']} shards, never split. "
        + ("The same numbers as on Kafka." if same else "Not the same numbers as on Kafka." if same is False else "")
    ).strip()
    return entry


def save(engine: str, entry: dict) -> None:
    """Write one engine's entry into results.json. Everything else in the file is kept."""
    found = json.loads(RESULTS.read_text()) if RESULTS.exists() else {}
    found.setdefault("engines", {})[engine] = entry
    RESULTS.write_text(json.dumps(found, indent=1) + "\n")


def make_room() -> list[str]:
    """Stop the containers neither job needs, to give Spark memory. Returns the ones that were running."""
    running = set(_docker("ps", "--format", "{{.Names}}").split())
    stopped = [name for name in MAKE_ROOM if name in running]
    if stopped:
        _docker("stop", *stopped)
    return stopped


def give_back(stopped: list[str]) -> None:
    if stopped:
        _docker("start", *stopped)


def main(argv: list[str] | None = None) -> int:
    engine = (argv or sys.argv[1:] or ["spark"])[0]
    if engine not in SPACES:
        print("engines: spark or flink")
        return 2
    say = lambda text: print(f"  {text}", flush=True)  # noqa: E731
    stopped = []
    try:
        if engine == "spark":
            stopped = make_room()
            if stopped:
                say(f"stopped {', '.join(stopped)} while Spark runs")
            row, error = run_spark(say=say), None
        else:
            from marigold_pipeline import flink

            if not flink.is_up():
                print("The Flink cluster does not answer on localhost:8081. From the project folder: docker compose --profile m6 up -d")
                return 2
            row, error = run_flink(say=say), None
    except Exception as failed:  # noqa: BLE001 - an engine that fails is written down as failed, never given a number
        text = str(failed)
        row, error = None, f"{type(failed).__name__}: {text[:300]}" + (f" ... {text[-900:]}" if len(text) > 300 else "")
    finally:
        give_back(stopped)
        if stopped:
            say(f"started {', '.join(stopped)} again")
    entry = describe(engine, row, error)
    save(engine, entry)
    if row is None:
        print(f"{LABELS[engine]} on Kinesis failed: {error}")
        return 1
    print(f"{LABELS[engine]} on Kinesis: lost {row['lost']}, counted twice {row['doubled']}, wrong minute {row['wrong_minute']}, set aside {row['set_aside']}  ({row['seconds']} s)")
    print(f"On Kafka (the scorecard): {', '.join(f'{k} {v}' for k, v in entry['kafka'].items())}")
    print(f"Written: {RESULTS}")
    return 0
