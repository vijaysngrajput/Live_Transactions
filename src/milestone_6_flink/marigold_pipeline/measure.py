"""Measure this milestone for the scorecard: fresh, fast, cost, effort, and two drills on real time.

Everything here uses the real programs: the Flink job in the Flink cluster, and the real
containers. Numbers from here depend on the computer.

How fresh is a number? With `--trace`, the job writes, for every payment, the moment it set the
payment's minute in the store (the cluster's clock; Docker keeps it in step with this computer's).
"""

import statistics
import subprocess
import threading
import time
from datetime import datetime
from pathlib import Path

import psycopg

from compare import tables
from compare.compare import compare
from generator import planted
from generator import play as stream
from generator.play import Sent
from marigold_pipeline import flink, kafka_tools, objectstore
from marigold_pipeline.config import (
    HOLD_SECONDS,
    IDLE_MINUTES,
    MILESTONE_DIR,
    PROJECT_DIR,
    STORE,
    Space,
)
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import counted, make_tables

OWN_CODE = (
    "job.py",
    "flink.py",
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
    "the Flink JobManager, which plans the job and keeps its checkpoints' list",
    "the Flink TaskManager, with three task slots and a Python process per slot",
    "the store, Postgres",
    "the dashboard, Grafana",
    "the schema registry",
    "the object store, for checkpoints and savepoints",
)
ON_CALL_CHECKS = (
    "Is every broker up?",
    "Does every partition have a leader, and two copies in sync?",
    "Is the Flink job RUNNING, and has it restarted?",
    "Is a checkpoint completed every five seconds, or are they failing?",
    "Is any task backpressured, on the Flink screen?",
    "How far behind the newest event is the watermark, and is a partition idle?",
    "How many late events and corrected clocks today, and why?",
    "Is the store up?",
    "Is a broker's disk full?",
    "How many messages are in the dead-letter queue, and why?",
    "Is the schema registry up?",
    "Is the object store up, and is there a savepoint before a deployment?",
)
CONTAINERS = (
    "marigold-kafka-1",
    "marigold-kafka-2",
    "marigold-store",
    "marigold-dashboard",
    "marigold-schemas",
    "marigold-s3",
    "marigold-flink-jm",
    "marigold-flink-tm",
)
KEEPS_UP_SECONDS = 5.0  # after the sender stops, the job has counted everything within this


def _fresh(where: Space) -> None:
    flink.cancel_all(f"marigold {where.name}")
    kafka_tools.reset(where)
    objectstore.forget(where)
    make_tables(STORE, where.schema, empty=True)


def _send_stream(
    where: Space, speed: float, start: datetime | None = None, end: datetime | None = None
) -> int:
    sender = Sender(where, version=2)
    for t in stream.at_speed(speed, start, end):
        sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
    sender.flush()
    return sender.sent


def _send_load(where: Space, rate: float, seconds: float) -> dict:
    sender = Sender(where, version=2)
    wallets = [t.wallet_id for t in stream.messages()]
    began = time.monotonic()
    for n, line in enumerate(stream.at_rate(rate, seconds)):
        sender.send(Sent(datetime.now(), wallets[n % len(wallets)], f"load-{n}", line, "payment"))
    sender.flush()
    return {"sent": sender.sent, "seconds": time.monotonic() - began}


def _scaled(speed: float) -> list[str]:
    """The job's rules in seconds, at the speed the stream is played: as pipeline.play passes them."""
    return [
        "--idle-seconds",
        f"{IDLE_MINUTES * 60 / speed:.3f}",
        "--hold-seconds",
        f"{HOLD_SECONDS / speed:.3f}",
    ]


def freshness(
    start: datetime = planted.at(12, 14), end: datetime = planted.at(12, 19), speed: float = 1.0
) -> dict:
    """How old is a number when the dashboard can read it? Five minutes of the stream, at real speed, one event at a time.

    The stream before `start` is sent first, as fast as it goes, so the wallets have their balances.
    """
    where = Space("m6_fresh")
    _fresh(where)
    job = flink.start(where, "--trace", *_scaled(speed))
    try:
        # The morning first, as fast as it goes: the wallets' balances must be there, as on a real day.
        # Started empty at 12:14, every wallet would look empty, and every payment would wait for a top-up.
        sender = Sender(where, version=2)
        morning = [t for t in stream.in_order(None, start)]
        for t in morning:
            sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
        sender.flush()
        _until_counted(where, len(morning), 300)
        began = time.time()
        _send_stream(where, speed, start, end)
        time.sleep(3)
    finally:
        flink.cancel(job)
    with psycopg.connect(STORE) as db:
        counted_at = dict(
            db.execute(f'SELECT transaction_id, at_ms FROM "{where.schema}".counted_at').fetchall()
        )
    ages = sorted(
        (counted_at[t.transaction_id] / 1000 - began) * speed
        - (t.event_time - start).total_seconds()
        for t in stream.in_order(start, end)
        if t.transaction_id in counted_at
    )
    return {
        "transactions": len(ages),
        "middle_seconds": round(statistics.median(ages), 2),
        "slowest_1_in_100_seconds": round(ages[max(0, -(-len(ages) * 99 // 100) - 1)], 2),
        "slowest_seconds": round(ages[-1], 2),
        "from": start.strftime("%H:%M"),
        "to": end.strftime("%H:%M"),
        "speed": speed,
    }


def _until_counted(where: Space, expected: int, seconds: float) -> float:
    began = time.monotonic()
    while time.monotonic() - began < seconds:
        if counted(STORE, where.schema) >= expected:
            return time.monotonic() - began
        time.sleep(0.1)
    return float("inf")


def drain(messages: int = 30000) -> dict:
    """How many transactions per second does the job count when a backlog is waiting for it?

    The topic is filled first. Then the job is started; the clock starts when all its tasks run.
    The hold is off: on load messages it would only add timers.
    """
    where = Space("m6_drain")
    _fresh(where)
    sent = _send_load(where, rate=messages / 1.5, seconds=1.5)["sent"]
    job = flink.start(where, "--no-hold")
    try:
        took = _until_counted(where, sent, 600)
        done = counted(STORE, where.schema)
    finally:
        flink.cancel(job)
    return {
        "messages": sent,
        "counted": done,
        "seconds": round(took, 1),
        "per_second": round(done / took) if took != float("inf") else 0,
    }


def load(
    rates: tuple[int, ...] = (250, 500, 1000, 1500, 2000, 3000, 4000), seconds: float = 4.0
) -> dict:
    """How many transactions per second can it take before it falls behind?

    A steady rate for a few seconds. It keeps up if it has counted everything within five seconds
    of the sender stopping.
    """
    where = Space("m6_load")
    steps = []
    for rate in rates:
        _fresh(where)
        job = flink.start(where, "--no-hold")
        try:
            sent = _send_load(where, rate, seconds)
            after = _until_counted(where, sent["sent"], 60)
        finally:
            flink.cancel(job)
        steps.append(
            {
                "asked_per_second": rate,
                "sent_per_second": round(sent["sent"] / sent["seconds"]),
                "caught_up_after_seconds": round(after, 1) if after != float("inf") else None,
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
    }


def _docker(*words: str) -> str:
    return subprocess.run(
        ["docker", *words], capture_output=True, text=True, timeout=120
    ).stdout.strip()


def cost() -> dict:
    """What does it use on this laptop? Memory of every container, and disk for the whole stream."""
    from marigold_pipeline.pipeline import play

    where = Space("m6_cost")
    run = play(where=where)  # the whole stream once, so the disk has the 90 minutes on it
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
    return {
        "containers": len(CONTAINERS),
        "container_memory_mb": memory,
        "memory_mb": sum(memory.values()),
        "topic_kb_on_both_brokers": topic_kb,
        "tables_kb": round(float(tables_kb)),
        # the newest checkpoint, as Flink reported it while the job ran: a cancelled job's checkpoints are deleted
        "checkpoint_kb": run.checkpoints.get("latest_kb", 0),
        "checkpoints_completed": run.checkpoints.get("completed", 0),
        "latest_checkpoint_kb": run.checkpoints.get("latest_kb", 0),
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


def stop_a_container(container: str, down_for: float = 20.0, speed: float = 30.0) -> dict:
    """A drill on real time: play the whole stream, and stop one container in the middle.

    The Flink job keeps running. Its writes to a store that is down wait and try again; its Kafka
    source finds the other broker. At the end the dashboard is held against the answer key.
    """
    where = Space("m6_drill")
    _fresh(where)
    job = flink.start(where, *_scaled(speed))
    done = {}

    def phones() -> None:
        done["sent"] = _send_stream(where, speed)

    sending = threading.Thread(target=phones)
    sending.start()
    try:
        time.sleep(20)
        _docker("stop", container)
        stopped = time.monotonic()
        time.sleep(down_for)
        _docker("start", container)
        while _docker("inspect", "--format", "{{.State.Health.Status}}", container) != "healthy":
            time.sleep(0.5)
        down_seconds = time.monotonic() - stopped
        sending.join(timeout=600)
        _until_counted(where, 1561, 180)
        restarts = flink.restarts(job)
    finally:
        flink.cancel(job)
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


def project_dir() -> Path:
    return PROJECT_DIR
