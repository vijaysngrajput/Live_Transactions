"""Measure this milestone for the scorecard: fresh, fast, cost, effort, and two drills on real time.

Everything here uses the real programs: three readers as three processes in one consumer
group, and the real containers. Numbers from here depend on the computer.
"""

import statistics
import subprocess
import sys
import tempfile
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
from marigold_pipeline import kafka_tools, scripts
from marigold_pipeline.config import (
    COMMIT_EVERY,
    MILESTONE_DIR,
    PARTITIONS,
    PROJECT_DIR,
    STORE,
    Space,
)
from marigold_pipeline.store import make_tables

OWN_CODE = ("store.py", "kafka_tools.py", "sender.py", "reader.py", "replay.py", "scripts.py", "schemas.py", "registry.py")
MOVING_PARTS = ("the sender", "Kafka broker 1, which is also the controller", "Kafka broker 2", "three readers in one group", "the store, Postgres", "the dashboard, Grafana", "the schema registry")
ON_CALL_CHECKS = (
    "Is every broker up?",
    "Does every partition have a leader, and two copies in sync?",
    "Is every reader in the group?",
    "How big is the lag, per partition?",
    "Is the store up?",
    "Is a broker's disk full?",
    "How many messages are in the dead-letter queue, and why?",
    "Is the schema registry up, and did the last release pass it?",
)
CONTAINERS = ("marigold-kafka-1", "marigold-kafka-2", "marigold-store", "marigold-dashboard", "marigold-schemas")


def _fresh(where: Space) -> None:
    kafka_tools.reset(where)
    make_tables(STORE, where.schema, empty=True)


def _readers(where: Space, count: int = PARTITIONS, *more: str) -> list[subprocess.Popen]:
    """Start `count` readers as their own programs, and wait until the group has shared the partitions."""
    team = []
    for n in range(count):
        command = [sys.executable, "-u", "-m", "marigold_pipeline", "--space", where.name, "read", "--name", f"reader-{n + 1}", *more]
        if more and "--trace" in more:
            command[command.index("--trace") + 1] = more[more.index("--trace") + 1] + f".{n + 1}"
        team.append(subprocess.Popen(command, cwd=MILESTONE_DIR, stdout=subprocess.PIPE, text=True))
    deadline, client = time.monotonic() + 60, kafka_tools.admin()
    while time.monotonic() < deadline:  # the group is settled when every partition has an owner
        try:
            members = client.describe_consumer_groups([where.group])[where.group].result(timeout=10).members
            owned = [len(m.assignment.topic_partitions) for m in members]
            if len(members) == count and sum(owned) == PARTITIONS and min(owned) >= 1:  # everybody has a partition
                return team
        except Exception:
            pass
        time.sleep(0.5)
    raise TimeoutError("The readers did not settle into a group within a minute.")


def _stop(team: list[subprocess.Popen]) -> None:
    for reader in team:
        if reader.poll() is None:
            reader.terminate()  # a tidy stop: the reader commits, and leaves the group
    for reader in team:
        try:
            reader.wait(timeout=20)
        except subprocess.TimeoutExpired:
            reader.kill()


def _wait_until_read(where: Space, expected: int, seconds: float = 90) -> None:
    """Wait until the store has counted at least `expected` transactions, or give up."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        made = tables.read_postgres(STORE, where.schema)["wallet_balance"]
        if sum(w["transactions"] for w in made.values()) >= expected:
            return
        time.sleep(0.5)


def freshness(start: datetime = planted.at(12, 14), end: datetime = planted.at(12, 19), speed: float = 1.0) -> dict:
    """How old is a number when the dashboard can read it? Five minutes of the stream, at real speed."""
    where = Space("m4_fresh")
    _fresh(where)
    with tempfile.TemporaryDirectory() as folder:
        trace = str(Path(folder) / "trace")
        team = _readers(where, PARTITIONS, "--trace", trace)
        try:
            began = time.time()
            scripts.send(where, speed, start, end, quiet=True)
            time.sleep(2.0)
        finally:
            _stop(team)
        counted_at: dict[str, float] = {}
        for path in Path(folder).glob("trace.*"):
            for row in path.read_text().splitlines():
                transaction_id, moment = row.split(",")
                counted_at.setdefault(transaction_id, float(moment))
    ages = sorted(
        (counted_at[t.transaction_id] - began) * speed - (t.event_time - start).total_seconds()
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


def drain(readers: int = PARTITIONS, messages: int = 30000, guarantee: str = "exactly-once") -> dict:
    """How many transactions per second can the readers count, when a backlog is waiting for them?

    The topic is filled first. Then the readers are started, and we time how long they need.
    `guarantee` "at-least-once" times milestone 2's way of counting, on the same laptop: the price of counting once.
    """
    where = Space(f"m4_drain_{readers}")
    _fresh(where)
    sent = scripts.send(where, rate=messages / 1.5, seconds=1.5, quiet=True)["sent"]
    team = _readers(where, readers, "--guarantee", guarantee)
    began, counted = time.monotonic(), 0
    try:
        while counted < sent and time.monotonic() - began < 180:
            time.sleep(0.2)
            counted = sum(w["transactions"] for w in tables.read_postgres(STORE, where.schema)["wallet_balance"].values())
        took = time.monotonic() - began
    finally:
        _stop(team)
    return {"readers": readers, "messages": sent, "seconds": round(took, 1), "per_second": round(counted / took), "guarantee": guarantee}


def load(rates: tuple[int, ...] = (500, 1000, 1500, 2000, 3000, 4000, 6000, 8000), seconds: float = 4.0, readers: int = PARTITIONS) -> dict:
    """How many transactions per second can it take before it falls behind?

    A steady rate for a few seconds. At the moment the sender stops we ask Kafka for the lag.
    More than half a second of work, on top of what is simply not committed yet, is "behind".
    """
    where = Space(f"m4_load_{readers}")
    steps = []
    for rate in rates:
        _fresh(where)
        team = _readers(where, readers)
        try:
            sent = scripts.send(where, rate=rate, seconds=seconds, quiet=True)
            behind = sum(row["lag"] for row in kafka_tools.lag(where))
        finally:
            _stop(team)
        steps.append(
            {
                "asked_per_second": rate,
                "sent_per_second": round(sent["sent"] / sent["seconds"]),
                "lag": behind,
                "keeps_up": behind <= rate * 0.5 + COMMIT_EVERY * readers and sent["sent"] / sent["seconds"] >= rate * 0.9,
            }
        )
        if not steps[-1]["keeps_up"]:
            break
    holding = [s["asked_per_second"] for s in steps if s["keeps_up"]]
    return {
        "readers": readers,
        "holds_per_second": max(holding) if holding else 0,
        "falls_behind_at_per_second": next((s["asked_per_second"] for s in steps if not s["keeps_up"]), None),
        "steps": steps,
        "seconds_per_step": seconds,
    }


def _docker(*words: str) -> str:
    return subprocess.run(["docker", *words], capture_output=True, text=True, timeout=120).stdout.strip()


def cost() -> dict:
    """What does it use on this laptop? Memory of every container, and disk for the whole stream."""
    from marigold_pipeline.pipeline import play

    where = Space("m4_cost")
    play(where=where)  # the whole stream once, so the disk has the 90 minutes on it
    memory = {}
    for row in _docker("stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", *CONTAINERS).splitlines():
        name, used = row.split()[0], row.split()[1]
        number = float("".join(c for c in used if c.isdigit() or c == "."))
        memory[name] = round(number * (1024 if "GiB" in used else 1) * (1 / 1024 if "KiB" in used else 1))
    topic_kb = sum(
        int(_docker("exec", box, "sh", "-c", f"du -sk /var/lib/kafka/data/{where.topic}-* | awk '{{s+=$1}} END {{print s}}'") or 0)
        for box in CONTAINERS[:2]
    )
    with psycopg.connect(STORE) as db:
        tables_kb = db.execute(
            "SELECT sum(pg_total_relation_size(c.oid)) / 1000 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind = 'r'",
            (where.schema,),
        ).fetchone()[0]
    reader = subprocess.Popen([sys.executable, "-m", "marigold_pipeline", "--space", where.name, "read", "--stop-when-idle", "3"], cwd=MILESTONE_DIR, stdout=subprocess.DEVNULL)
    time.sleep(2.5)
    reader_mb = psutil.Process(reader.pid).memory_info().rss / 1_000_000
    reader.wait(timeout=30)
    return {
        "containers": len(CONTAINERS),
        "container_memory_mb": memory,
        "memory_mb": sum(memory.values()) + round(reader_mb * PARTITIONS),
        "reader_memory_mb": round(reader_mb, 1),
        "topic_kb_on_both_brokers": topic_kb,
        "tables_kb": round(float(tables_kb)),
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
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
                docstrings.update(range(first.lineno, first.end_lineno + 1))
    skip = (tokenize.COMMENT, tokenize.NL, tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT, tokenize.ENDMARKER)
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

    Three real readers run as three programs. A reader that dies is started again, as an
    operator would. At the end the dashboard is held against the answer key.
    """
    where = Space("m4_drill")
    _fresh(where)
    team = _readers(where)
    restarts, done = 0, {}

    def phones() -> None:
        done.update(scripts.send(where, speed, quiet=True))

    sending = threading.Thread(target=phones)
    sending.start()
    try:
        time.sleep(6)
        _docker("stop", container)
        stopped = time.monotonic()
        time.sleep(down_for)
        _docker("start", container)
        while "healthy" not in _docker("inspect", "--format", "{{.State.Health.Status}}", container):
            time.sleep(0.5)
        down_seconds = time.monotonic() - stopped
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            for n, reader in enumerate(team):  # the operator: start a reader that died
                if reader.poll() is not None:
                    restarts += 1
                    command = [sys.executable, "-u", "-m", "marigold_pipeline", "--space", where.name, "read", "--name", f"reader-{n + 1}"]
                    team[n] = subprocess.Popen(command, cwd=MILESTONE_DIR, stdout=subprocess.PIPE, text=True)
            made = tables.read_postgres(STORE, where.schema)["wallet_balance"]
            if not sending.is_alive() and sum(w["transactions"] for w in made.values()) >= 1561:
                break
            time.sleep(1)
        sending.join(timeout=60)
        time.sleep(3)
    finally:
        _stop(team)
        if "running" not in _docker("inspect", "--format", "{{.State.Status}}", container):
            _docker("start", container)
    result = compare(tables.read_postgres(STORE, where.schema))
    return {
        "container": container,
        "down_seconds": round(down_seconds, 1),
        "sent": done.get("sent", 0),
        "reader_restarts": restarts,
        "lost": result["lost"],
        "doubled": result["doubled"],
    }


def project_dir() -> Path:
    return PROJECT_DIR


def sizes() -> dict:
    """How big is a message? The whole stream, in JSON as milestone 3 sent it, and in Avro with a schema id."""
    from marigold_pipeline import registry
    from marigold_pipeline.sender import Sender

    where = Space("m4_sizes")
    kafka_tools.reset(where)
    sender = Sender(where, version=1)
    lines = [t.line() for t in stream.messages()]
    avro = [len(sender.encode(line)) for line in lines]
    plain = [len(line.encode()) for line in lines]
    kafka_tools.delete_topic(where.topic)
    kafka_tools.delete_topic(where.dlq)
    registry.forget(where)
    return {"messages": len(lines), "json_bytes": round(sum(plain) / len(plain)), "avro_bytes": round(sum(avro) / len(avro))}
