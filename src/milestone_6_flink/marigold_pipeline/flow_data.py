"""Build the numbers shown on milestone_6_flow.html and milestone_6_recap.html.

The pages must never show a number typed by hand. This script plays the fixed stream once
through this milestone's real Flink job, a quiet day, to know what the job did with every
message. Every drill, and milestones 5's numbers, are read from the scorecard, where each was
measured on the real cluster.

    uv run python -m marigold_pipeline.flow_data          write the pages' data
    uv run python -m marigold_pipeline.flow_data --check  fail if a page is out of date

It needs the m6 containers: docker compose --profile m6 up -d. It never touches the space `m6`.
"""

import json
import re
import subprocess
import sys
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path

from generator import planted
from generator.catalog import MERCHANTS, STREAM_START
from generator.generate import messages
from marigold_pipeline.config import (
    ALLOWED_LATENESS_HOURS,
    CHECKPOINT_SECONDS,
    COPIES,
    HOLD_SECONDS,
    IDLE_MINUTES,
    KAFKA,
    MILESTONE_DIR,
    PARALLELISM,
    PROJECT_DIR,
    WATERMARK_MINUTES,
)
from marigold_pipeline.pipeline import DRILLS, play

PAGE = MILESTONE_DIR / "milestone_6_flow.html"
RECAP_PAGE = MILESTONE_DIR / "milestone_6_recap.html"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
PLANTED = PROJECT_DIR / "answer_key" / "planted_cases.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)
SPACE = "m6_pages"

SAY = {
    1: "one",
    2: "two",
    3: "three",
    4: "four",
    5: "five",
    6: "six",
    7: "seven",
    8: "eight",
    9: "nine",
    10: "ten",
}
SAY_TIMES = {1: "once", 2: "twice", 3: "three times"}

QUESTION = "How much money moved in the last minute, how old is that number, and can I trust it?"
WAS_WRONG = "A payment later than the watermark is dropped, and nobody is told. A partition that falls behind loses its late messages. A phone with a wrong clock is set aside, not counted. And the answer is a micro-batch old."
STILL_WRONG = "It has only run on one laptop, on a quiet day and its drills. Nobody is told when it falls behind, and nobody has seen ten times the traffic or one merchant that takes most of it."
NEXT = "milestone 7, run it live. A store many readers can ask at once, monitoring and alerts, ten times the load, a hot key, replay and backfill, and what it all costs."

# The words this milestone teaches. The meanings are the same as in GLOSSARY.md.
WORDS = {
    "One event at a time": "Each event goes through the job as it arrives, with no batch to wait for. A number is as old as the slowest step.",
    "Keyed state": "State kept per key, such as per wallet, in the task that owns the key. Flink moves every event to the task of its key.",
    "Timer": "A call-back a keyed function asks for: at a time on the computer's clock, or when the watermark passes a moment.",
    "Watermark per partition": "Each source task keeps its own watermark. An operator that reads several takes the lowest, so one partition cannot move time for the others.",
    "Idle partition": "A partition with nothing for a while. Flink stops waiting for it, so the watermark can move on.",
    "Side output": "A second output of an operator, for records that need another road, such as late events.",
    "Allowed lateness": f"How long a minute's totals are kept after the watermark has passed the minute, so that a late payment can still be added to it. {SAY[ALLOWED_LATENESS_HOURS].capitalize()} hours here; a payment later than that is recorded, and not counted.",
    "Savepoint": "A checkpoint taken by hand, to stop a job and start a new version where the old one stopped.",
    "Task slot": "A share of a TaskManager that runs one parallel copy of the job's operators.",
    "Parallelism": f"How many parallel copies of each operator run. Here {SAY[PARALLELISM]}: one per partition.",
    "Backpressure": "A slow operator makes the ones before it wait. Flink shows it on its screen, task by task.",
}

STRIPS = ["Monitoring"]
BEFORE = {
    "phones": "sender: Avro, a registered schema",
    "transport": "Kafka, and a dead-letter queue",
    "processor": "one Spark job: micro-batches, one watermark per query",
    "store": "Postgres: totals, once per batch",
    "dashboard": "Grafana",
}
AFTER = {
    "phones": "sender: Avro, a registered schema",
    "transport": "Kafka, and a dead-letter queue",
    "processor": "one Flink job: one event at a time, a watermark per partition, keyed state",
    "store": "Postgres: totals, late events, corrected clocks",
    "dashboard": "Grafana",
}

LEARNED = [
    [
        "Never drop a late event without a record.",
        f"Keep the minute's totals until the watermark is {ALLOWED_LATENESS_HOURS} hours past it, add the late payment to its own minute, and send it to a side output too.",
    ],
    [
        "A watermark per partition.",
        "Each partition keeps its own; the job takes the lowest. One wrong clock moves only its own partition, and a slow partition holds time back instead of losing data.",
    ],
    [
        "A partition that goes quiet needs a rule.",
        "Without one, no minute is ever closed. With idleness, the others move time on, and what the quiet one sends later is late, and kept.",
    ],
    [
        "One key from start to finish keeps order.",
        "A second key_by mixes the order of a key's events. The wallet is the first key: repeats, balance and the hold live in its state.",
    ],
    [
        "Keyed state and a timer can wait for an event that comes later.",
        f"A payment before its top-up waits, up to {HOLD_SECONDS} seconds, instead of taking the wallet below zero.",
    ],
    [
        "A savepoint is how a job is stopped on purpose.",
        "The new version starts from it, with the same state and offsets. Each write sets a total, so a restore counts nothing twice.",
    ],
]

QUIZ = [
    {
        "question": "A phone was offline for forty minutes. What did milestone 5 do with its payments, and what does this job do?",
        "answer": f"Milestone 5 found them older than its watermark and dropped them, without a record. This job keeps each minute's totals until the watermark is {ALLOWED_LATENESS_HOURS} hours past the minute: the late payment is added to its own minute, the minute's total is written again, and the payment is written to a side output of late events, so it can be counted and explained.",
    },
    {
        "question": "Spark lost hundreds of transactions to one phone two hours ahead. Why does a watermark per partition lose none?",
        "answer": "Each source task keeps its own watermark, and an operator that reads several takes the lowest. The wrong clock moves only its own partition's watermark two hours ahead; the other two hold the job's watermark where it belongs, so no honest event becomes late. Its own payment still lands in its phone's minute, which is why the job also corrects a clock that is ahead of the time the message was sent.",
    },
    {
        "question": "When would you choose Spark, and when Flink, for this pipeline?",
        "answer": "Spark when a number a few seconds old is fine and a backlog must be counted fast: micro-batches write in bulk, and the team knows DataFrames. Flink when the number must be fresh to the second, late and out-of-order events must be kept, and per-key logic needs state and timers, such as holding a payment until its top-up. Flink is the harder of the two to run.",
    },
]


def case(n: int) -> dict:
    """A planted case of the answer key: its events, its moments. A caption reads them, never types them."""
    return next(c for c in json.loads(PLANTED.read_text())["cases"] if c["case"] == n)


def at(iso: str) -> datetime:
    return datetime.fromisoformat(iso)


def batch_every() -> str:
    """Milestone 5's micro-batch period, as its scorecard note says it: '2 seconds'."""
    return note_number(measured(5, "middle"), r"A batch every (\d+ seconds)")


QUIET = f"{planted.QUIET_FROM:%H:%M} to {planted.QUIET_UNTIL:%H:%M}"
QUIET_MINUTES = SAY[int((planted.QUIET_UNTIL - planted.QUIET_FROM).total_seconds() // 60)]
STOP_AT = f"{planted.READER_DOWN_FROM:%H:%M}"


def ms(moment) -> int:
    """A moment as milliseconds since 11:30:00, the start of the stream."""
    return round((moment - STREAM_START).total_seconds() * 1000)


def measured(milestone: int, name: str) -> dict:
    """One row of the scorecard, as it was measured. A page never measures again: it reads the file."""
    rows = json.loads(SCORECARD.read_text())["rows"]
    return next(r for r in rows if r["milestone"] == milestone and r["name"] == name)


def note_number(row: dict, pattern: str) -> str:
    found = re.search(pattern, row["note"])
    if not found:
        raise ValueError(
            f"The note of {row['name']} has no {pattern!r}: measure milestone {row['milestone']} again."
        )
    return found.group(1)


def backlog_size() -> str:
    """How many messages were waiting in the backlog drain: read from the scorecard, never typed."""
    return note_number(measured(6, "backlog"), r"([\d,]+) messages were in the topic")


def money(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


@lru_cache(maxsize=1)
def quiet():
    """The quiet day, played once through the Flink job: what it did with every message."""
    return play(where=SPACE)


# ---- A close-up is a short strip of each partition: eight cells, a marker, and some labels ----

CELLS = 8
RUNNING = ["running"] * 3
GOOD = {s: "good" for s in range(8)}


def tape(
    tones: dict[int, str] | None = None, head: int = CELLS, labels: dict[int, str] | None = None
) -> dict:
    cells = [""] * CELLS
    for slot, tone in (tones or {}).items():
        cells[slot] = tone
    return {
        "cells": cells,
        "head": head,
        "labels": [{"slot": s, "text": t} for s, t in (labels or {}).items()],
    }


def lane_of(wallet: str) -> int:
    """The partition the quiet day's run put a wallet on: a close-up draws it on that lane."""
    return next(p for t, p in quiet().partition_of.items() if t.startswith(wallet + "-"))


def lanes(
    tones: dict[int, str], head: int = CELLS, labels: dict[int, str] | None = None, lane: int = 1
) -> list[dict]:
    return [tape(tones, head, labels if p == lane else None) for p in range(3)]


def step(
    caption: str,
    tapes: list[dict],
    readers: list[str],
    shows: dict,
    dots: list | None = None,
    **more,
) -> dict:
    """One step of a close-up. `more` may hold: note, note_tone, dlq, registry, flash, ids, late, kept, checkpoint, watermark, side."""
    return {
        "caption": caption,
        "tapes": tapes,
        "readers": readers,
        "shows": shows,
        "dots": dots or [],
        **more,
    }


def shows(title: str, value: str, sub: str, tone: str = "") -> dict:
    return {"title": title, "value": value, "sub": sub, "tone": tone}


# ---- What milestone 5 still got wrong ----


def late_steps() -> list[dict]:
    lost, late = measured(5, "lost"), case(11)["events"]
    return [
        step(
            f"W077's phone has no signal from {late[0]['happened_at'][11:16]} to {late[0]['sent_time'][11:16]}. {SAY[len(late)].capitalize()} payments wait on it: "
            + ", ".join(f"one of {e['happened_at'][11:16]}" for e in late)
            + ".",
            lanes(
                {0: "good", 1: "good", 2: "wait", 3: "wait"},
                2,
                {3: "waiting on the phone"},
                lane_of("W077"),
            ),
            RUNNING,
            shows(
                "Payments waiting on W077's phone",
                str(len(measured(6, "lost")["late"])),
                " and ".join(e["happened_at"][11:16] for e in late),
            ),
        ),
        step(
            f"At {late[0]['sent_time'][11:16]} they arrive. Spark's watermark is past {at(late[0]['sent_time']) - timedelta(minutes=WATERMARK_MINUTES):%H:%M}: they are older, so they are late. Spark drops them, and writes nothing about it.",
            lanes(
                {0: "good", 1: "good", 2: "bad", 3: "bad"}, 4, {3: "late: dropped"}, lane_of("W077")
            ),
            RUNNING,
            shows(
                "Lost on a quiet day, milestone 5",
                str(lost["value"]),
                "two of them late, dropped in silence",
                "bad",
            ),
            late={"lane": lane_of("W077"), "count": 2},
        ),
        step(
            "Money that moved is in no minute at all, and nobody is told. What is missing: keep a late payment, add it to its own minute, and keep a record of it.",
            lanes(
                {0: "good", 1: "good", 2: "bad", 3: "bad"}, 4, {3: "late: dropped"}, lane_of("W077")
            ),
            RUNNING,
            shows("Late payments kept", "0", "milestone 5", "bad"),
            note="we need: keep late events, and correct their minute",
            note_tone="bad",
        ),
    ]


def partition_steps() -> list[dict]:
    row = measured(5, "quiet_partition")
    return [
        step(
            f"Partition {planted.QUIET_PARTITION} gets nothing from {QUIET}. Its phones' messages are held back, then all arrive at once.",
            [
                tape({0: "good", 1: "good", 2: "wait", 3: "wait", 4: "wait"}, 2, {4: "held back"}),
                tape(GOOD),
                tape(GOOD),
            ],
            RUNNING,
            shows(f"Held back on partition {planted.QUIET_PARTITION}", f"{row['held']}", QUIET),
        ),
        step(
            f"Spark's query keeps one watermark across all partitions. The other two moved it on. When partition 0 wakes up, {row['value']} of its {row['held']} messages are older than it: dropped.",
            [
                tape(
                    {0: "good", 1: "good", 2: "bad", 3: "bad", 4: "bad", 5: "good"},
                    6,
                    {4: "dropped"},
                ),
                tape(GOOD),
                tape(GOOD),
            ],
            RUNNING,
            shows(
                "Dropped from the quiet partition", str(row["value"]), f"of {row['held']}", "bad"
            ),
            late={"lane": 0, "count": 3},
        ),
        step(
            "What is missing: a watermark per partition, so a slow one holds time back instead of losing its data, and a rule for one that stays quiet.",
            [
                tape(
                    {0: "good", 1: "good", 2: "bad", 3: "bad", 4: "bad", 5: "good"},
                    6,
                    {4: "dropped"},
                ),
                tape(GOOD),
                tape(GOOD),
            ],
            RUNNING,
            shows("Watermarks", "one per query", "not one per partition", "bad"),
            note="we need: a watermark per partition",
            note_tone="bad",
        ),
    ]


def clock_steps() -> list[dict]:
    naive, lost = measured(5, "wrong_clock"), measured(5, "lost")
    aside = int(note_number(lost, r"The (\d+) messages of the phone"))
    clock = case(13)["events"][0]
    ahead = SAY[round((at(clock["event_time"]) - at(clock["happened_at"])).total_seconds() / 3600)]
    return [
        step(
            f"W102's phone clock is {ahead} hours ahead. With no clock rule, Spark believed it: its one watermark jumped {ahead} hours, and {naive['value']:,} transactions were lost in all.",
            lanes(
                {0: "good", 1: "bad", 2: "bad", 3: "bad", 4: "bad", 5: "bad", 6: "bad", 7: "bad"},
                8,
                {6: "all late"},
                lane_of("W102"),
            ),
            RUNNING,
            shows("Lost in all, no clock rule", f"{naive['value']:,}", "milestone 5", "bad"),
            late={"lane": lane_of("W102"), "count": 3},
        ),
        step(
            f"With its clock rule, milestone 5 set W102's {aside} messages aside. Time was safe, but a real top-up and a real payment were never counted.",
            lanes(
                {0: "good", 1: "wait", 2: "good", 3: "good"}, 4, {1: "set aside"}, lane_of("W102")
            ),
            RUNNING,
            shows("Set aside, not counted", str(aside), "a real customer", "bad"),
            dlq={
                "count": str(aside),
                "label": "set aside: a wrong clock",
                "lit": True,
                "dot": True,
                "lane": lane_of("W102"),
            },
        ),
        step(
            "What is missing: one wrong clock must not move time for the others, and its events should be counted at the time they were sent.",
            lanes(
                {0: "good", 1: "wait", 2: "good", 3: "good"}, 4, {1: "set aside"}, lane_of("W102")
            ),
            RUNNING,
            shows("A wrong clock", "not counted", "milestone 5", "bad"),
            note="we need: count a wrong clock when it was sent",
            note_tone="bad",
        ),
    ]


def batch_steps() -> list[dict]:
    fresh = measured(5, "middle")
    return [
        step(
            "Spark reads the topic in micro-batches. A payment waits for the next batch, then for the batch to run, then for the write.",
            lanes(GOOD),
            RUNNING,
            shows(
                "A batch every",
                f"{note_number(fresh, r'A batch every (\d+) seconds')} s",
                "then the batch itself",
            ),
        ),
        step(
            f"In the middle, a number on the dashboard is {fresh['value']} s old. The spend alert must fire while the customer is still at the till.",
            lanes(GOOD),
            RUNNING,
            shows(
                "How old is the number, in the middle", f"{fresh['value']} s", "milestone 5", "bad"
            ),
            note="we need: one event at a time",
            note_tone="bad",
        ),
    ]


# ---- The proof ----


def proof_steps() -> list[dict]:
    lost, naive, part, fresh = (
        measured(6, n) for n in ("lost", "wrong_clock", "quiet_partition", "middle")
    )
    late = case(11)["events"]
    fresh5 = measured(5, "middle")
    return [
        step(
            f"W077's payments arrive at {late[0]['sent_time'][11:16]}, older than the watermark. This job keeps each minute's totals until the watermark is {ALLOWED_LATENESS_HOURS} hours past the minute: they are added to {' and '.join(e['happened_at'][11:16] for e in late)}, and written to a side output of late events too. Lost on a quiet day: {lost['value']}.",
            lanes(
                {0: "good", 1: "good", 2: "good", 3: "focus"}, 4, {3: "late: kept"}, lane_of("W077")
            ),
            RUNNING,
            shows(
                "Lost on a quiet day",
                str(lost["value"]),
                f"late, kept and counted: {len(lost['late'])}",
                "good",
            ),
            kept={"lane": lane_of("W077"), "count": 2},
            side={"late": len(lost["late"]), "clocks": len(lost["corrected"])},
            note="late, kept, and its minute corrected",
            note_tone="good",
        ),
        step(
            f"A watermark per partition. With no clock rule, W102 moves only its own partition's watermark: the job takes the lowest of the three. Lost: {naive['value']}, where Spark lost {measured(5, 'wrong_clock')['value']:,}. With the rule, its {len(lost['corrected'])} events are counted at the time they were sent.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Lost to one wrong clock, no rule",
                str(naive["value"]),
                "a watermark per partition",
                "good",
            ),
            side={"late": len(lost["late"]), "clocks": len(lost["corrected"])},
            note="the lowest watermark is the job's",
            note_tone="good",
        ),
        step(
            f"The quiet partition: after {IDLE_MINUTES} minutes with nothing, it is idle and time moves on: {part['closed_idle']} minutes closed while it was quiet. Its {part['late']} late messages are kept. Lost: {part['value']}. With no idleness, {part['closed_no_idle']} minutes closed: the watermark waits for it.",
            [
                tape(
                    {0: "good", 1: "good", 2: "focus", 3: "focus", 4: "focus", 5: "good"},
                    6,
                    {4: "late: kept"},
                ),
                tape(GOOD),
                tape(GOOD),
            ],
            RUNNING,
            shows(
                "Lost from the quiet partition",
                str(part["value"]),
                f"Spark: {measured(5, 'quiet_partition')['value']}",
                "good",
            ),
            kept={"lane": 0, "count": 3},
            side={"late": part["late"] + len(lost["late"]), "clocks": len(lost["corrected"])},
        ),
        step(
            f"One event at a time: in the middle, a number is {fresh['value']} s old, where Spark's was {fresh5['value']} s.",
            lanes(GOOD),
            RUNNING,
            shows(
                "How old is the number, in the middle",
                f"{fresh['value']} s",
                f"milestone 5: {fresh5['value']} s",
                "good",
            ),
        ),
    ]


def order_steps() -> list[dict]:
    row = measured(6, "order")
    wallet, cents = next(iter(row["no_hold_wallets"].items()))
    pair = case(3)["events"]
    return [
        step(
            f"W090 tops up {money(pair[0]['amount_cents'])} at {pair[0]['happened_at'][11:19]}, and pays {(at(pair[1]['happened_at']) - at(pair[0]['happened_at'])).total_seconds():g} seconds later. This time the payment reaches the job first.",
            lanes({0: "good", 1: "focus", 2: "focus"}, 3, {2: "payment first"}, lane_of("W090")),
            RUNNING,
            shows("Arrives first", "the payment", "the top-up is behind it"),
        ),
        step(
            f"Counted as it comes, the payment takes {wallet} to {money(cents)}. The alert team would call a customer who did nothing wrong. Wallets seen below zero: {row['no_hold']}.",
            lanes({0: "good", 1: "bad", 2: "good"}, 3, {1: "below zero"}, lane_of("W090")),
            RUNNING,
            shows(
                "Wallets seen below zero, no hold",
                str(row["no_hold"]),
                f"{wallet} at {money(cents)}",
                "bad",
            ),
        ),
        step(
            f"So the wallet's keyed state holds a payment that would take it below zero, and sets a timer for {HOLD_SECONDS} s. The top-up comes, and both are counted in the order they happened. Wallets seen below zero: {row['value']}.",
            lanes({0: "good", 1: "good", 2: "good"}, 3, {2: "in order"}, lane_of("W090")),
            RUNNING,
            shows(
                "Wallets seen below zero, with the hold",
                str(row["value"]),
                "keyed state and a timer",
                "good",
            ),
            ids=True,
            flash={"lane": lane_of("W090"), "text": "held: waiting for its top-up", "tone": "wait"},
            note="keyed state, and a timer",
            note_tone="good",
        ),
    ]


def survive_steps() -> list[dict]:
    saved, killed, lost = (
        measured(6, "savepoint"),
        measured(6, "kill_taskmanager"),
        measured(6, "lost"),
    )
    return [
        step(
            f"Every {CHECKPOINT_SECONDS} seconds the job takes a checkpoint: each operator's state and each source's offsets, at the same point of the stream, in the object store. {lost['checkpoints']} on a quiet day.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Checkpoints on a quiet day",
                str(lost["checkpoints"]),
                f"one every {CHECKPOINT_SECONDS} seconds",
                "good",
            ),
            checkpoint={"lit": True, "dot": True},
        ),
        step(
            f"A new version of the code: at {STOP_AT} the job is stopped with a savepoint, and the new job starts from it. Lost {saved['lost']}, counted twice {saved['doubled']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Stopped with a savepoint, started from it",
                f"lost {saved['lost']}, twice {saved['doubled']}",
                "a planned stop",
                "good",
            ),
            checkpoint={"lit": True, "dot": True},
        ),
        step(
            f"At {STOP_AT} the TaskManager is killed. Flink restarts the job by itself from its last checkpoint ({killed['restarts']} restart), and reads again what came after it. Each write sets a total. Lost {killed['lost']}, counted twice {killed['doubled']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "The TaskManager killed",
                f"lost {killed['lost']}, twice {killed['doubled']}",
                "restored from a checkpoint",
                "good",
            ),
            checkpoint={"lit": True},
            flash={
                "lane": 1,
                "text": "TaskManager killed: restored from the last checkpoint",
                "tone": "wait",
            },
        ),
    ]


def price_steps() -> list[dict]:
    m5, m6 = (lambda n: measured(5, n)), (lambda n: measured(6, n))
    return [
        step(
            f"{m6('containers')['value'] - m5('containers')['value']} more containers: a JobManager and a TaskManager. {m6('containers')['value']} containers, {m6('memory')['value']:,} MB in all; Flink alone is {m6('memory')['flink_mb']:,} MB.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Memory in all",
                f"{m6('memory')['value']:,} MB",
                f"milestone 5: {m5('memory')['value']:,} MB",
                "bad",
            ),
        ),
        step(
            f"With {backlog_size()} messages waiting, the job counts {m6('backlog')['value']:,} a second, where Spark's batches counted {m5('backlog')['value']:,}. Python functions are handed one record at a time, and each write to the store is its own.",
            lanes(GOOD),
            RUNNING,
            shows(
                "A backlog, counted",
                f"{m6('backlog')['value']:,} a second",
                f"milestone 5: {m5('backlog')['value']:,}",
                "bad",
            ),
        ),
        step(
            f"And the hardest tool of the project to run: a cluster, a Python process per slot, savepoints before every deployment. Things on-call must check: {m6('on_call')['value']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Things on-call must check",
                str(m6("on_call")["value"]),
                f"milestone 5: {m5('on_call')['value']}",
                "bad",
            ),
        ),
    ]


def chapters() -> list[dict]:
    lunch = {"from": ms(planted.at(12, 28)), "to": ms(planted.at(12, 38)), "speed": 3, "loop": True}
    m5 = lambda n: measured(5, n)  # noqa: E731
    return [
        {
            "id": "was",
            "tone": "story",
            "scene": "m5",
            "mode": "run",
            **lunch,
            "kicker": "Where we are",
            "title": "Milestone 5 counts by event time, in micro-batches",
            "text": "This is where milestone 5 ended. Every payment that is counted is in the minute it happened. Watch 12:33: a phone that was offline for forty minutes sends two payments, and they fall out of the job. The next four parts are what is still wrong.",
            "points": [
                "Too late is dropped, in silence.",
                "One watermark per query: a slow partition loses its data.",
                "A wrong clock is set aside, not counted.",
                "Every number waits for a batch.",
            ],
            "words": [],
        },
        {
            "id": "late",
            "tone": "fault",
            "scene": "m5",
            "mode": "closeup",
            "kicker": "Problem 1",
            "title": "Too late is dropped in silence",
            "text": "A watermark makes every minute final in time. Spark drops what is later than it.",
            "issue": "Two payments forty minutes late are older than the watermark when they arrive. Spark drops them, and writes nothing about it.",
            "fix": f"Keep each minute's totals until the watermark is {ALLOWED_LATENESS_HOURS} hours past it, add the late payment to its own minute, and send it to a side output. Part 7, step 1.",
            "points": [],
            "words": ["Allowed lateness", "Side output"],
            "steps": late_steps(),
        },
        {
            "id": "partition",
            "tone": "fault",
            "scene": "m5",
            "mode": "closeup",
            "kicker": "Problem 2",
            "title": "A slow partition loses its data",
            "text": "One watermark across all partitions follows the fastest one.",
            "issue": f"Partition {planted.QUIET_PARTITION} is quiet for {QUIET_MINUTES} minutes. When it wakes, {m5('quiet_partition')['value']} of its messages are older than the watermark, and dropped.",
            "fix": f"A watermark per partition: the job takes the lowest. A quiet one is called idle after {IDLE_MINUTES} minutes, and what it sends later is kept. Part 7, step 3.",
            "points": [],
            "words": ["Watermark per partition", "Idle partition"],
            "steps": partition_steps(),
        },
        {
            "id": "clock",
            "tone": "fault",
            "scene": "m5",
            "mode": "closeup",
            "kicker": "Problem 3",
            "title": "A wrong clock: set aside, or everything lost",
            "text": "One phone two hours ahead, and one watermark for all.",
            "issue": f"With no rule, {m5('wrong_clock')['value']:,} transactions are lost in all. With the rule, the phone's real top-up and payment are set aside, not counted.",
            "fix": "A watermark per partition keeps the wrong clock to its own partition, and the job counts its events at the time they were sent. Part 7, step 2.",
            "points": [],
            "words": [],
            "steps": clock_steps(),
        },
        {
            "id": "batch",
            "tone": "fault",
            "scene": "m5",
            "mode": "closeup",
            "kicker": "Problem 4",
            "title": "Every number waits for a batch",
            "text": "A spend alert that fires after the customer has left is too late.",
            "issue": f"A number is {m5('middle')['value']} s old in the middle: a batch every {batch_every()}, and the batch's own time.",
            "fix": "One event at a time. Part 7, step 4.",
            "points": [],
            "words": ["One event at a time"],
            "steps": batch_steps(),
        },
        {
            "id": "flink",
            "tone": "fix",
            "scene": "m6",
            "mode": "run",
            **lunch,
            "kicker": "So: Flink",
            "title": "One Flink job: one event at a time, a watermark per partition",
            "text": "The four problems ask for four things: keep late events, a watermark per partition, a wrong clock counted when it was sent, and no batches. Watch the same lunchtime on a Flink cluster: at 12:33, W077's payments are kept.",
            "points": [
                f"A JobManager plans the job; a TaskManager runs it in {PARALLELISM} task slots, one per partition.",
                "Each source task keeps its own watermark; the job takes the lowest.",
                "The wallet is the first key: its state drops repeats, keeps the balance, and holds a payment that came before its top-up.",
                f"Each minute's totals are kept until the watermark is {ALLOWED_LATENESS_HOURS} hours past it; a late payment is added to it, and to a side output.",
            ],
            "words": ["Keyed state", "Task slot", "Parallelism"],
        },
        {
            "id": "proof",
            "tone": "fix",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "The proof",
            "title": "The four problems, on the Flink job",
            "text": "Each problem, played again on this milestone's cluster, and measured.",
            "points": [],
            "words": [],
            "steps": proof_steps(),
        },
        {
            "id": "order",
            "tone": "fix",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "One more",
            "title": "A payment that arrives before its top-up",
            "text": "The question milestone 5 never asked: what if the events of one wallet arrive in the wrong order?",
            "points": [],
            "words": ["Timer"],
            "steps": order_steps(),
        },
        {
            "id": "survive",
            "tone": "fix",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "Stop and start",
            "title": "Checkpoints, and a savepoint",
            "text": "A job is stopped on purpose for every new version, and by accident when a machine dies.",
            "points": [],
            "words": ["Savepoint"],
            "steps": survive_steps(),
        },
        {
            "id": "price",
            "tone": "fault",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "The price",
            "title": "What Flink costs",
            "text": "Fresher, and nothing lost. Paid for in containers, in a slower backlog, and in the hardest tool of the project.",
            "issue": f"{measured(6, 'containers')['value'] - measured(5, 'containers')['value']} more containers. Python functions written one record at a time count a backlog far slower than Spark's batches.",
            "fix": "Not fixed: it is the price. When to choose which is on the recap page.",
            "points": [],
            "words": ["Backpressure"],
            "steps": price_steps(),
        },
    ]


ABOUT_THE_SAME_SECONDS = 0.2


def _verdict(before, after) -> dict:
    """For a number where less is better. Worked out here, never typed on the page."""
    if after == before:
        return {"word": "the same", "tone": "same"}
    return (
        {"word": "better", "tone": "good"}
        if after < before
        else {"word": "worse: the price", "tone": "bad"}
    )


def changed() -> list[dict]:
    """What milestone 6 changed: milestone 5 next to milestone 6, measured."""
    one = lambda name: measured(5, name)  # noqa: E731
    two = lambda name: measured(6, name)  # noqa: E731
    return [
        {
            "ask": "On a quiet day, how many are lost?",
            "before": str(one("lost")["value"]),
            "after": str(two("lost")["value"]),
            "verdict": _verdict(one("lost")["value"], two("lost")["value"]),
            "problem": "Late payments dropped past the watermark; a wrong clock set aside.",
            "fix": f"{len(two('lost')['late'])} late payments kept and counted; {len(two('lost')['corrected'])} events of a wrong clock counted at the time they were sent.",
        },
        {
            "ask": "One wrong clock, no clock rule: lost",
            "before": f"{one('wrong_clock')['value']:,}",
            "after": str(two("wrong_clock")["value"]),
            "verdict": _verdict(one("wrong_clock")["value"], two("wrong_clock")["value"]),
            "problem": "One watermark per query jumped two hours.",
            "fix": "A watermark per partition: the job takes the lowest.",
        },
        {
            "ask": f"A partition quiet for {QUIET_MINUTES} minutes: lost",
            "before": str(one("quiet_partition")["value"]),
            "after": str(two("quiet_partition")["value"]),
            "verdict": _verdict(one("quiet_partition")["value"], two("quiet_partition")["value"]),
            "problem": "The other partitions moved the one watermark on.",
            "fix": f"Idle after {IDLE_MINUTES} minutes; what it sent later was late, and kept.",
        },
        {
            "ask": "Counted twice, on a quiet day?",
            "before": str(one("doubled")["value"]),
            "after": str(two("doubled")["value"]),
            "verdict": _verdict(one("doubled")["value"], two("doubled")["value"]),
            "problem": "Dropped in the job's state, within the watermark.",
            "fix": "Dropped in the wallet's state.",
        },
        {
            "ask": "How old is the number?",
            "before": f"half within {one('middle')['value']} s",
            "after": f"half within {two('middle')['value']} s",
            "verdict": _verdict(one("middle")["value"], two("middle")["value"]),
            "problem": f"A micro-batch every {batch_every()}.",
            "fix": "One event at a time.",
        },
        {
            "ask": f"{backlog_size()} messages wait. How fast are they counted?",
            "before": f"{one('backlog')['value']:,} a second",
            "after": f"{two('backlog')['value']:,} a second",
            "verdict": {"word": "better", "tone": "good"}
            if two("backlog")["value"] > one("backlog")["value"]
            else {"word": "worse: the price", "tone": "bad"},
            "problem": "Batches, written in bulk.",
            "fix": "Python functions, one record at a time, each write on its own.",
        },
        {
            "ask": "What does it run?",
            "before": f"{one('containers')['value']} containers, {one('memory')['value']:,} MB",
            "after": f"{two('containers')['value']} containers, {two('memory')['value']:,} MB",
            "verdict": _verdict(one("containers")["value"], two("containers")["value"]),
            "problem": "Spark on the laptop, and the object store.",
            "fix": "A JobManager and a TaskManager in Docker, and the object store.",
        },
        {
            "ask": "What must the person on call check?",
            "before": f"{one('on_call')['value']} things",
            "after": f"{two('on_call')['value']} things",
            "verdict": _verdict(one("on_call")["value"], two("on_call")["value"]),
            "problem": "The job's queries, the batch time, the watermark, the checkpoint, the state.",
            "fix": "Restarts, failed checkpoints, backpressure, idle partitions, late events, and a savepoint before a deployment.",
        },
        {
            "ask": "How much code of our own?",
            "before": f"{one('lines')['value']} lines",
            "after": f"{two('lines')['value']} lines",
            "verdict": _verdict(one("lines")["value"], two("lines")["value"]),
            "problem": "A page of DataFrame code.",
            "fix": "Keyed functions with state and timers, and a REST client for the cluster.",
        },
    ]


STATUS = {"counted": 0, "set aside": 1, "late, kept": 4, "clock corrected": 5}


@lru_cache(maxsize=1)
def _built() -> str:
    run = quiet()
    late = {r["transaction_id"] for r in run.late}
    corrected = {r["transaction_id"] for r in run.corrected}
    names = sorted(MERCHANTS)
    categories = ["", "cafe", "groceries", "pharmacy", "restaurant", "transport"]

    def status(t) -> int:
        return (
            STATUS["late, kept"]
            if t.transaction_id in late
            else STATUS["clock corrected"]
            if t.transaction_id in corrected
            else STATUS["counted"]
        )

    m5_page = MILESTONE_DIR.parent / "milestone_5_spark" / "milestone_5_flow.html"
    m5_events = json.loads(MARKER.search(m5_page.read_text(encoding="utf-8")).group(2))["events"]
    spark_status = {e[0]: e[8] for e in m5_events}
    spark_lost = {k for k, v in spark_status.items() if v}
    data = {
        "milestone": 6,
        "of": 7,
        "title": "The same job in Apache Flink",
        "lede": "Milestone 5 puts every counted payment in the minute it happened, in micro-batches. This page plays a lunchtime on it, and shows what it still gets wrong: "
        "late payments dropped in silence, a slow partition that loses its data, a wrong clock not counted, and numbers a batch old. Then one Flink job, one event at a time, and what it costs.",
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "day": f"{STREAM_START:%A} {STREAM_START.day} {STREAM_START:%B %Y}",
        "brokers": len(KAFKA.split(",")),
        "copies_words": SAY_TIMES[COPIES],
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "scenes": {
            "m5": {
                "kind": "kafka",
                "shared": False,
                "lanes": 3,
                "sender": "send, Avro v2",
                "transport": "Kafka + registry",
                "processor": "one Spark job",
                "store": "Postgres: totals",
                "reader_lines": ["1 event time", "2 drop repeats", "3 sum, per batch"],
                "reader_tag": "WORKER",
                "reader_file": "task",
                "parts": ["registry", "dlq", "spark", "state", "checkpoint"],
                "dlq": "0",
                "registry": [[1, "ok"], [2, "ok"]],
                "event_time": True,
                "batch_ms": int(note_number(measured(5, "middle"), r"A batch every (\d+) seconds"))
                * 1000,
                "watermark_ms": WATERMARK_MINUTES * 60000,
                "twice": str(measured(5, "doubled")["value"]),
                "status": 8,
            },
            "m6": {
                "kind": "kafka",
                "shared": False,
                "lanes": 3,
                "sender": "send, Avro v2",
                "transport": "Kafka + registry",
                "processor": "one Flink job",
                "store": "Postgres: totals",
                "reader_lines": ["1 decode, clock", "2 wallet: keyed", "3 minute: keyed"],
                "reader_tag": "SLOT",
                "reader_file": "task",
                "parts": ["registry", "dlq", "flink", "state", "checkpoint", "side"],
                "dlq": "0",
                "registry": [[1, "ok"], [2, "ok"]],
                "event_time": True,
                "keeps_late": True,
                "watermark_ms": WATERMARK_MINUTES * 60000,
                "lateness_ms": ALLOWED_LATENESS_HOURS * 3600000,
                "lateness_words": f"{SAY[ALLOWED_LATENESS_HOURS]} hours",
                "checkpoint_s": CHECKPOINT_SECONDS,
                "checkpoint_words": f"{SAY[CHECKPOINT_SECONDS]} seconds",
                "slots": PARALLELISM,
                "twice": str(measured(6, "doubled")["value"]),
                "status": 9,
            },
        },  # fmt: skip
        "categories": categories,
        "merchants": [""] + [MERCHANTS[m][0] for m in names],
        # One row per message, in the order it was sent: id, kind, cents, category, merchant, sent (ms after 11:30),
        # happened (ms after 11:30), partition, what milestone 5's Spark job did (0 counted, 1 set aside, 2 dropped as late),
        # and what this Flink job did (0 counted, 4 late but kept, 5 clock corrected): on a quiet day it sets nothing aside.
        "events": [
            [
                t.transaction_id,
                t.kind[0],
                t.amount_cents,
                categories.index(t.merchant_category),
                names.index(t.merchant_id) + 1 if t.merchant_id else 0,
                ms(t.sent_time),
                ms(t.happened_at),
                run.partition_of[t.transaction_id],
                spark_status.get(t.transaction_id, 0),
                status(t),
            ]
            for t in messages()
        ],  # fmt: skip
        "chapters": chapters(),
        "words": [{"term": term, "meaning": meaning} for term, meaning in WORDS.items()],
        "changed": changed(),
        "still_wrong": STILL_WRONG,
        "next": NEXT,
    }
    assert spark_lost, "milestone 5's page has no lost events: build it first"
    return json.dumps(data)


def build() -> dict:
    return json.loads(_built())


def _tests() -> int:
    listed = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q"],
        cwd=MILESTONE_DIR,
        capture_output=True,
        text=True,
    ).stdout
    found = re.search(r"(\d+) tests? collected", listed)
    return int(found.group(1)) if found else 0


def build_recap(tests: int | None = None) -> dict:
    m5, m6 = (lambda n: measured(5, n)), (lambda n: measured(6, n))
    rows = json.loads(SCORECARD.read_text())["rows"]
    notebooks = len(list((MILESTONE_DIR / "notebooks").glob("0*.ipynb")))
    recap = {
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "problems": [
            {
                "title": "Too late is dropped in silence",
                "before": f"lost {m5('lost')['value']} on a quiet day",
                "need": "Keep late events, correct their minute",
                "word": "Allowed lateness, side output",
                "after": f"lost {m6('lost')['value']}, {len(m6('lost')['late'])} late kept",
            },
            {
                "title": "A slow partition loses its data",
                "before": f"{m5('quiet_partition')['value']} dropped",
                "need": "A watermark per partition, and a rule for a quiet one",
                "word": "Watermark per partition, idle partition",
                "after": f"lost {m6('quiet_partition')['value']}",
            },
            {
                "title": "A wrong clock",
                "before": f"{m5('wrong_clock')['value']:,} lost with no rule; set aside with it",
                "need": "Keep it to its own partition, count it when it was sent",
                "word": "Watermark per partition",
                "after": f"lost {m6('wrong_clock')['value']} with no rule; counted with it",
            },
            {
                "title": "Every number waits for a batch",
                "before": f"{m5('middle')['value']} s in the middle",
                "need": "One event at a time",
                "word": "One event at a time",
                "after": f"{m6('middle')['value']} s",
            },
        ],
        "choose": [
            {
                "pick": "Spark",
                "when": "A number a few seconds old is fine; a backlog must be counted fast; the team knows DataFrames and SQL.",
                "measured": f"A backlog at {m5('backlog')['value']:,} a second; {m5('middle')['value']} s old in the middle; {m5('containers')['value']} containers.",
            },
            {
                "pick": "Flink",
                "when": "Fresh to the second; late and out-of-order events must be kept; per-key logic needs state and timers.",
                "measured": f"Lost {m6('lost')['value']} on a quiet day; {m6('middle')['value']} s old in the middle; a backlog at {m6('backlog')['value']:,} a second; {m6('containers')['value']} containers.",
            },
        ],
        "runs": [
            {"what": r["label"], "value": r["value"], "unit": r["unit"]}
            for r in rows
            if r["milestone"] == 6 and r["factor"] in ("correct", "survives")
        ],  # fmt: skip
        "headline": {
            "before": str(m5("lost")["value"]),
            "after": str(m6("lost")["value"]),
            "fresh": str(m6("middle")["value"]),
        },
        "trigger": note_number(m5("middle"), r"A batch every (\d+ seconds)"),
        "flink": {
            "lateness_words": f"{SAY[ALLOWED_LATENESS_HOURS]} hours",
            "checkpoint_words": f"{SAY[CHECKPOINT_SECONDS]} seconds",
            "slots": PARALLELISM,
        },
        "scene_text": {
            "before": {
                "aria": "Milestone 5's pipeline: phones, the sender with the schema registry and Avro, Kafka, one Spark job with contract and clock gates and three workers, its state, a checkpoint, the dead-letter queue, the store",
                "note": "the job keeps its own place",
                "bad": False,
                "sender": "send, Avro v2",
                "reader": ["1 event time", "2 drop repeats", "3 sum, per batch"],
                "store": "Postgres: totals",
            },
            "after": {
                "aria": f"Phones, the sender with the schema registry and Avro, Kafka, one Flink job with decode and clock gates and {PARALLELISM} task slots, keyed state, a checkpoint every {CHECKPOINT_SECONDS} seconds, a side output of late events and corrected clocks, the dead-letter queue, the store",
                "note": "a watermark per partition",
                "bad": False,
                "sender": "send, Avro v2",
                "reader": ["1 decode, clock", "2 wallet: keyed", "3 minute: keyed"],
                "store": "Postgres: totals",
            },
        },  # fmt: skip
        "before": BEFORE,
        "after": AFTER,
        "strips": STRIPS,
        "changed": changed(),
        "learned": [{"title": title, "text": text} for title, text in LEARNED],
        "words": [{"term": term, "meaning": meaning} for term, meaning in WORDS.items()],
        "quiz": QUIZ,
        "still_wrong": STILL_WRONG,
        "next": NEXT,
        "numbers": {
            "notebooks": notebooks,
            "tests": _tests() if tests is None else tests,
            # the faults this milestone plays: pipeline.DRILLS (less a quiet day) and the two container drills
            "drills": len([d for d in DRILLS if d != "none"])
            + len(
                {
                    r["command"]
                    for r in rows
                    if r["milestone"] == 6 and "drills.stop_" in r["command"]
                }
            ),
            "planted_cases_fixed": len(
                [c for c in json.loads(PLANTED.read_text())["cases"] if c["fixed_in"] == 6]
            ),
            "words": len(WORDS),
        },
    }
    recap["headings"] = {
        "eyebrow": "Milestone 6 of 7",
        "problems": f"{SAY[len(recap['problems'])].capitalize()} problems, measured on milestone 5 first",
        "learned": f"{SAY[len(recap['learned'])].capitalize()} things",
        "quiz": f"{SAY[len(recap['quiz'])].capitalize()} questions",
    }
    return recap


def _read(page: Path) -> dict:
    return json.loads(MARKER.search(page.read_text(encoding="utf-8")).group(2))


def page_data() -> dict:
    return _read(PAGE)


def recap_page_data() -> dict:
    return _read(RECAP_PAGE)


def _write(page: Path, data: dict) -> None:
    html = page.read_text(encoding="utf-8")
    block = "\n" + json.dumps(data, indent=1) + "\n"
    page.write_text(
        MARKER.sub(lambda m: m.group(1) + block + m.group(3), html, count=1), encoding="utf-8"
    )


def main(argv: list[str] | None = None) -> int:
    check = "--check" in (argv if argv is not None else sys.argv[1:])
    flow, recap = build(), build_recap()
    if check:
        stale = [
            p.name
            for p, new, old in ((PAGE, flow, page_data()), (RECAP_PAGE, recap, recap_page_data()))
            if new != old
        ]
        if stale:
            print(
                f"Out of date: {', '.join(stale)}. Run: uv run python -m marigold_pipeline.flow_data"
            )
            return 1
        print("Both pages are up to date.")
        return 0
    _write(PAGE, flow)
    _write(RECAP_PAGE, recap)
    print(f"Wrote {PAGE.name}: {len(flow['events'])} events, {len(flow['chapters'])} chapters.")
    print(f"Wrote {RECAP_PAGE.name}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
