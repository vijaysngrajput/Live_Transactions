"""Measure this milestone for the scorecard: fresh, fast, cost and effort.

"Correct" and "survives" are counted by the compare script after a run or a drill. The four
factors here need a clock or a ruler, so they are measured on the two real programs:
the reader runs as its own process, as it would in real use.

Numbers from here depend on the computer. The scorecard says on which one they were measured.
"""

import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

import psutil

from generator import planted
from generator import play as stream
from marigold_pipeline import log_file, scripts
from marigold_pipeline.config import MILESTONE_DIR, Paths
from marigold_pipeline.pipeline import play

# What counts as "our own code": the two scripts and what they need. Not the page builder,
# not this file, not the command line.
OWN_CODE = ("store.py", "log_file.py", "reader.py", "direct.py", "scripts.py")
MOVING_PARTS = ("the sender", "the events file", "the reader", "the store, a SQLite file")
ON_CALL_CHECKS = (
    "Is the reader running?",
    "How many lines is the reader behind?",
    "Is the disk full?",
)


def _reader(where: Paths, *more: str) -> subprocess.Popen:
    """Start the reader as its own program, following the events file."""
    where.reset()
    command = [sys.executable, "-m", "marigold_pipeline", "--data", str(where.folder), "read", "--from", "file", *more]
    process = subprocess.Popen(command, cwd=MILESTONE_DIR, stdout=subprocess.DEVNULL)
    time.sleep(0.6)  # give it a moment to start
    return process


def _stop(process: subprocess.Popen) -> None:
    process.terminate()
    process.wait(timeout=10)


def freshness(
    start: datetime = planted.at(12, 14), end: datetime = planted.at(12, 19), speed: float = 1.0
) -> dict:
    """How old is a number when the dashboard can read it?

    Five minutes of the stream are played at real speed. For every transaction we take the
    moment the reader had counted it, less the moment the transaction happened.
    The five minutes include the phone that was offline for four of them.
    """
    with tempfile.TemporaryDirectory() as folder:
        where = Paths(Path(folder))
        trace = Path(folder) / "trace.csv"
        reader = _reader(where, "--trace", str(trace))
        try:
            began = time.time()
            scripts.send(where, "file", speed, start, end, quiet=True)
            time.sleep(1.0)
        finally:
            _stop(reader)
        counted_at = {}
        for row in trace.read_text().splitlines():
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


def load(rates: tuple[int, ...] = (500, 1000, 2000, 4000, 8000, 16000), seconds: float = 4.0) -> dict:
    """How many transactions per second can it take before it falls behind?

    The sender writes at a steady rate for a few seconds. At the moment it stops we count the
    lines the reader has not read yet. More than a quarter of a second of work is "behind".
    """
    steps = []
    for rate in rates:
        with tempfile.TemporaryDirectory() as folder:
            where = Paths(Path(folder))
            reader = _reader(where)
            try:
                began = time.monotonic()
                sent = scripts.send(where, "file", rate=rate, seconds=seconds, quiet=True)["sent"]
                took = time.monotonic() - began
                behind = log_file.lines_waiting(where.events_file, log_file.read_place(where.place_file))
            finally:
                _stop(reader)
        steps.append(
            {
                "asked_per_second": rate,
                "sent_per_second": round(sent / took),
                "lines_behind": behind,
                "keeps_up": behind <= rate * 0.25 and sent / took >= rate * 0.9,
            }
        )
        if not steps[-1]["keeps_up"]:
            break
    holding = [s["asked_per_second"] for s in steps if s["keeps_up"]]
    return {
        "holds_per_second": max(holding) if holding else 0,
        "falls_behind_at_per_second": next((s["asked_per_second"] for s in steps if not s["keeps_up"]), None),
        "steps": steps,
        "seconds_per_step": seconds,
    }


def cost() -> dict:
    """What does it use on this laptop? Memory of the reader, and disk for the whole stream."""
    with tempfile.TemporaryDirectory() as folder:
        where = Paths(Path(folder))
        reader = _reader(where)
        try:
            scripts.send(where, "file", speed=600.0, end=planted.at(12, 0), quiet=True)
            time.sleep(0.5)
            reader_mb = psutil.Process(reader.pid).memory_info().rss / 1_000_000
        finally:
            _stop(reader)
        play("file", "after", folder=where)  # the whole stream, to measure the disk
        disk = {p.name: p.stat().st_size for p in (where.events_file, where.database, where.place_file)}
    sender_mb = psutil.Process().memory_info().rss / 1_000_000
    return {
        "containers": 0,
        "reader_memory_mb": round(reader_mb, 1),
        "sender_memory_mb": round(sender_mb, 1),
        "disk_bytes": disk,
        "disk_kb": round(sum(disk.values()) / 1000),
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
