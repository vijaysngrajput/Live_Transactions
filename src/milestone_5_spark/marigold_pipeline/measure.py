"""Measure this milestone for the scorecard: fresh, fast, cost, effort, and two drills on real time.

Everything here uses the real programs: the Spark job with its three queries, and the real
containers. Numbers from here depend on the computer.

How fresh is a number? Spark reports, for every micro-batch, the offset it read up to in each
partition. The job writes the batch, and we note the time. The sender notes the partition and
the offset of every transaction. So we know, for each transaction, when the batch that carried
it reached the store.
"""

import json
import statistics
import subprocess
import threading
import time
from datetime import datetime
from pathlib import Path

import psutil
import psycopg

from compare import tables
from compare.compare import compare
from generator import planted
from generator import play as stream
from generator.play import Sent
from marigold_pipeline import kafka_tools, objectstore
from marigold_pipeline.config import BUCKET, MILESTONE_DIR, PROJECT_DIR, STORE, TRIGGER, Space
from marigold_pipeline.job import Job, session
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import make_tables

OWN_CODE = (
    "job.py",
    "scripts.py",
    "store.py",
    "kafka_tools.py",
    "sender.py",
    "schemas.py",
    "registry.py",
    "objectstore.py",
)
MOVING_PARTS = (
    "the sender",
    "Kafka broker 1, which is also the controller",
    "Kafka broker 2",
    "the Spark job: a driver and three workers",
    "the store, Postgres",
    "the dashboard, Grafana",
    "the schema registry",
    "the object store, for the checkpoints",
)
ON_CALL_CHECKS = (
    "Is every broker up?",
    "Does every partition have a leader, and two copies in sync?",
    "Is the Spark job running, with its three queries?",
    "Does a batch take longer than the trigger? Then the job is behind.",
    "How far behind the newest event is the watermark?",
    "Is the store up?",
    "Is a broker's disk full?",
    "How many messages are in the dead-letter queue, and why?",
    "Is the schema registry up?",
    "Is the object store up, and is the checkpoint written around each batch?",
    "Is the state growing?",
)
CONTAINERS = (
    "marigold-kafka-1",
    "marigold-kafka-2",
    "marigold-store",
    "marigold-dashboard",
    "marigold-schemas",
    "marigold-s3",
)
KEEPS_UP_SECONDS = 5.0  # after the sender stops: two triggers of two seconds, and one batch


def _fresh(where: Space) -> None:
    kafka_tools.reset(where)
    objectstore.forget(where)
    make_tables(STORE, where.schema, empty=True)


def _read_up_to(job: Job) -> int:
    """How many messages the job has read, over all partitions: from its last progress report."""
    progress = (
        job.queries[-1].lastProgress if job.queries else None
    )  # the dead-letter query reads every message
    if not progress or not progress.get("sources"):
        return 0
    return sum(_ends(progress).values())


def _ends(progress) -> dict[int, int]:
    """The offset a batch read up to, per partition. Spark gives it as JSON text."""
    ends = progress["sources"][0].get("endOffset") or "{}"
    ends = json.loads(ends) if isinstance(ends, str) else ends
    return {int(p): int(o) for partitions in ends.values() for p, o in partitions.items()}


def _wait_until_running(job: Job, seconds: float = 120) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if all(q.lastProgress for q in job.queries):
            return
        time.sleep(0.2)
    raise TimeoutError("The Spark job did not start its first batch within two minutes.")


def freshness(
    start: datetime = planted.at(12, 14), end: datetime = planted.at(12, 19), speed: float = 1.0
) -> dict:
    """How old is a number when the dashboard can read it? Five minutes of the stream, at real speed, with a batch every two seconds."""
    where = Space("m5_fresh")
    _fresh(where)
    session()  # Spark starts once, before the clock runs
    written: list[
        tuple[float, dict]
    ] = []  # (when a batch of money per minute reached the store, the offsets it read up to)
    job = Job(where, trigger=TRIGGER).start()
    _wait_until_running(job)
    sender = Sender(where, version=2)
    seen: set[int] = set()

    def watch() -> None:  # every batch of the minutes query: when it was done, and how far it read
        while not stop.is_set():
            for p in job.queries[0].recentProgress:
                if p["batchId"] not in seen and p.get("sources"):
                    seen.add(p["batchId"])
                    done = (
                        datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")).timestamp()
                        + p["durationMs"].get("triggerExecution", 0) / 1000
                    )
                    written.append((done, _ends(p)))
            time.sleep(0.2)

    stop = threading.Event()
    watcher = threading.Thread(target=watch)
    watcher.start()
    try:
        began = time.time()
        for t in stream.at_speed(speed, start, end):
            sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
        sender.flush()
        time.sleep(float(TRIGGER.split()[0]) * 3)
    finally:
        stop.set()
        watcher.join()
        job.stop()

    def counted_at(partition: int, offset: int) -> float | None:
        for done, ends in sorted(written, key=lambda w: w[0]):
            if ends.get(partition, 0) > offset:
                return done
        return None

    ages = []
    for t in stream.in_order(start, end):
        place = sender.offset_of.get(t.transaction_id)
        moment = counted_at(*place) if place else None
        if moment is not None:
            ages.append((moment - began) * speed - (t.event_time - start).total_seconds())
    ages.sort()
    return {
        "transactions": len(ages),
        "batches": len(written),
        "middle_seconds": round(statistics.median(ages), 2),
        "slowest_1_in_100_seconds": round(ages[max(0, -(-len(ages) * 99 // 100) - 1)], 2),
        "slowest_seconds": round(ages[-1], 2),
        "from": start.strftime("%H:%M"),
        "to": end.strftime("%H:%M"),
        "speed": speed,
        "trigger": TRIGGER,
    }


def _send_load(where: Space, rate: float, seconds: float) -> dict:
    sender = Sender(where, version=2)
    wallets = [t.wallet_id for t in stream.messages()]
    began = time.monotonic()
    for n, line in enumerate(stream.at_rate(rate, seconds)):
        sender.send(Sent(datetime.now(), wallets[n % len(wallets)], f"load-{n}", line, "payment"))
    sender.flush()
    return {"sent": sender.sent, "seconds": time.monotonic() - began}


def drain(messages: int = 30000) -> dict:
    """How many transactions per second does the job read, check and add up, when a backlog is waiting for it?

    The topic is filled first. Then the job is started, and we time how long it needs. Spark is
    started before the clock runs: the time is the job's, not the JVM's.
    """
    where = Space("m5_drain")
    _fresh(where)
    sent = _send_load(where, rate=messages / 1.5, seconds=1.5)["sent"]
    session()
    began = time.monotonic()
    job = Job(where, trigger="0 seconds").start()
    try:
        job.catch_up()
        took = time.monotonic() - began
        read = _read_up_to(job)
    finally:
        job.stop()
    return {
        "messages": sent,
        "read": read,
        "seconds": round(took, 1),
        "per_second": round(read / took),
    }


def load(
    rates: tuple[int, ...] = (500, 1000, 1500, 2000, 3000, 4000, 6000, 8000), seconds: float = 4.0
) -> dict:
    """How many transactions per second can it take before it falls behind?

    A steady rate for a few seconds, with the job running on its two-second trigger. A
    micro-batch job is always up to one trigger behind, by design. So "keeps up" here means: it
    has read everything within five seconds of the sender stopping (two triggers and a batch).
    """
    where = Space("m5_load")
    session()
    steps = []
    for rate in rates:
        _fresh(where)
        job = Job(where, trigger=TRIGGER).start()
        try:
            _wait_until_running(job)
            sent = _send_load(where, rate, seconds)
            stopped = time.monotonic()
            while _read_up_to(job) < sent["sent"] and time.monotonic() - stopped < 60:
                time.sleep(0.1)
            after = time.monotonic() - stopped
        finally:
            job.stop()
        steps.append(
            {
                "asked_per_second": rate,
                "sent_per_second": round(sent["sent"] / sent["seconds"]),
                "caught_up_after_seconds": round(after, 1),
                "keeps_up": after <= KEEPS_UP_SECONDS
                and sent["sent"] / sent["seconds"] >= rate * 0.9,
            }
        )
        if not steps[-1]["keeps_up"]:
            break
    holding = [s["asked_per_second"] for s in steps if s["keeps_up"]]
    return {
        "holds_per_second": max(holding) if holding else 0,
        "falls_behind_at_per_second": next(
            (s["asked_per_second"] for s in steps if not s["keeps_up"]), None
        ),
        "steps": steps,
        "seconds_per_step": seconds,
        "trigger": TRIGGER,
    }


def _docker(*words: str) -> str:
    return subprocess.run(
        ["docker", *words], capture_output=True, text=True, timeout=120
    ).stdout.strip()


def _spark_memory_mb() -> float:
    """The memory of the JVM that runs Spark: a child of this Python program."""
    java = [p for p in psutil.Process().children(recursive=True) if "java" in p.name().lower()]
    return sum(p.memory_info().rss for p in java) / 1_000_000


def cost() -> dict:
    """What does it use on this laptop? Memory of every container and of Spark, and disk for the whole stream."""
    from marigold_pipeline.pipeline import play

    where = Space("m5_cost")
    play(where=where)  # the whole stream once, so the disk has the 90 minutes on it
    spark_mb = _spark_memory_mb()
    memory = {}
    for row in _docker(
        "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", *CONTAINERS
    ).splitlines():
        name, used = row.split()[0], row.split()[1]
        number = float("".join(c for c in used if c.isdigit() or c == "."))
        memory[name] = round(
            number * (1024 if "GiB" in used else 1) * (1 / 1024 if "KiB" in used else 1)
        )
    topic_kb = sum(
        int(
            _docker(
                "exec",
                box,
                "sh",
                "-c",
                f"du -sk /var/lib/kafka/data/{where.topic}-* | awk '{{s+=$1}} END {{print s}}'",
            )
            or 0
        )
        for box in CONTAINERS[:2]
    )
    with psycopg.connect(STORE) as db:
        tables_kb = db.execute(
            "SELECT sum(pg_total_relation_size(c.oid)) / 1000 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind = 'r'",
            (where.schema,),
        ).fetchone()[0]
    s3 = objectstore.client()
    checkpoint_bytes, checkpoint_files = 0, 0
    for key in objectstore.objects(where.name + "/"):
        checkpoint_bytes += s3.head_object(Bucket=BUCKET, Key=key)["ContentLength"]
        checkpoint_files += 1
    return {
        "containers": len(CONTAINERS),
        "container_memory_mb": memory,
        "spark_memory_mb": round(spark_mb),
        "memory_mb": sum(memory.values()) + round(spark_mb),
        "topic_kb_on_both_brokers": topic_kb,
        "tables_kb": round(float(tables_kb)),
        "checkpoint_kb": round(checkpoint_bytes / 1000),
        "checkpoint_files": checkpoint_files,
    }


def code_lines(path: Path) -> int:
    """Lines of code in one file: not blank, not a comment, not inside a docstring. SQL in a string counts.

    Python's own parser finds the docstrings, and its tokenizer finds the comments.
    """
    import ast
    import io
    import tokenize

    text = path.read_text()
    docstrings = set()
    for node in ast.walk(ast.parse(text)):
        if (
            isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body
        ):
            first = node.body[0]
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
            ):
                docstrings.update(range(first.lineno, first.end_lineno + 1))
    skip = (
        tokenize.COMMENT,
        tokenize.NL,
        tokenize.NEWLINE,
        tokenize.INDENT,
        tokenize.DEDENT,
        tokenize.ENDMARKER,
    )
    code = set()
    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        if token.type not in skip:
            code.update(n for n in range(token.start[0], token.end[0] + 1) if n not in docstrings)
    return len(code)


def effort() -> dict:
    """What must a person know and do to run it?"""
    package = MILESTONE_DIR / "marigold_pipeline"
    lines = sum(code_lines(package / name) for name in OWN_CODE)
    return {
        "moving_parts": len(MOVING_PARTS),
        "the_parts": list(MOVING_PARTS),
        "lines_of_our_own_code": lines,
        "files_counted": list(OWN_CODE),
        "on_call_checks": len(ON_CALL_CHECKS),
        "the_checks": list(ON_CALL_CHECKS),
    }


def stop_a_container(container: str, down_for: float = 20.0, speed: float = 300.0) -> dict:
    """A drill on real time: play the whole stream fast, and stop one container in the middle.

    The Spark job runs on its two-second trigger. A job whose query failed is started again
    from its checkpoint, as an operator would. At the end the dashboard is held against the answer key.
    """
    where = Space("m5_drill")
    _fresh(where)
    session()
    job = Job(where, trigger=TRIGGER).start()
    _wait_until_running(job)
    restarts, done = 0, {}

    def phones() -> None:
        sender = Sender(where, version=2)
        for t in stream.at_speed(speed):
            sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
        sender.flush()
        done["sent"] = sender.sent

    sending = threading.Thread(target=phones)
    sending.start()
    try:
        time.sleep(6)
        _docker("stop", container)
        stopped = time.monotonic()
        time.sleep(down_for)
        _docker("start", container)
        while _docker("inspect", "--format", "{{.State.Health.Status}}", container) != "healthy":
            time.sleep(0.5)
        down_seconds = time.monotonic() - stopped
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            if any(
                not q.isActive for q in job.queries
            ):  # the operator: start the job again, from its checkpoint
                job.stop()
                restarts += 1
                job = Job(where, trigger=TRIGGER).start()
            if not sending.is_alive() and _read_up_to(job) >= done.get("sent", 0):
                break
            time.sleep(1)
        sending.join(timeout=60)
        job.catch_up()
    finally:
        job.stop()
        if "running" not in _docker("inspect", "--format", "{{.State.Status}}", container):
            _docker("start", container)
    result = compare(tables.read_postgres(STORE, where.schema))
    return {
        "container": container,
        "down_seconds": round(down_seconds, 1),
        "sent": done.get("sent", 0),
        "job_restarts": restarts,
        "reader_restarts": restarts,
        "lost": result["lost"],
        "doubled": result["doubled"],
    }


def project_dir():
    return PROJECT_DIR
