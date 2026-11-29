"""Build the numbers shown on milestone_5_flow.html and milestone_5_recap.html.

The pages must never show a number typed by hand. This script plays the fixed stream through
this milestone's real Spark job: a quiet day, the wrong clock without its rule, a quiet partition,
and the drills. Milestone 4's numbers, and the drills on real time, are read from the scorecard.

    uv run python -m marigold_pipeline.flow_data          write the pages' data
    uv run python -m marigold_pipeline.flow_data --check  fail if a page is out of date

It needs Kafka, Postgres, the schema registry and the object store: docker compose --profile m5 up -d.
It never touches the space `m5`, your own run.
"""

import json
import re
import subprocess
import sys
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path

from generator import planted
from generator import play as stream
from generator.catalog import MERCHANTS, STREAM_START
from generator.generate import messages
from marigold_pipeline import kafka_tools
from marigold_pipeline.config import MILESTONE_DIR, PROJECT_DIR, TRIGGER, WATERMARK, Space
from marigold_pipeline.pipeline import CHUNK_MINUTES, _chunk, play

PAGE = MILESTONE_DIR / "milestone_5_flow.html"
RECAP_PAGE = MILESTONE_DIR / "milestone_5_recap.html"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
PLANTED = PROJECT_DIR / "answer_key" / "planted_cases.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)
SPACE = "m5_pages"

QUESTION = "How much money moved in the last minute, how old is that number, and can I trust it?"
WAS_WRONG = "We add up by the minute a message arrives, so a phone that was offline puts its money in the wrong minute. And every check is one call to Postgres per transaction."
STILL_WRONG = "A payment later than the watermark is dropped, and nobody is told. A partition that falls behind loses its late messages. A phone with a wrong clock is set aside, not counted. And the answer is a micro-batch old."
NEXT = "milestone 6, Apache Flink. One event at a time, a watermark per partition, late events kept and counted, and state with timers."

# The words this milestone teaches. The meanings are the same as in GLOSSARY.md.
WORDS = {
    "Event time": "When the event happened, by the clock of the phone that made it.",
    "Processing time": "When the pipeline sees the event. Later than event time, and by a different amount each time.",
    "Window": "A group of events by event time. Tumbling: fixed size, no overlap. Sliding: fixed size, overlapping. Session: closed by a gap.",
    "Watermark": "The job's rule for how long to wait: the latest event time seen, less a delay. Five minutes here.",
    "Late event": "An event older than the watermark when it arrives. Spark drops it.",
    "State": "What a stream job remembers between batches: here, the ids it has seen and the sums so far.",
    "Checkpoint": "The offsets a job will read, saved before each batch, and its state, saved after it, so that a new job can carry on.",
    "Micro-batch": "Everything that arrived since the last trigger, read, counted and written together.",
    "Output mode": "What a batch writes. Update: every row that changed. Append: a window once, when it is final.",
    "Idempotent write": "A write that changes nothing when it is done twice. Here, each row is set to its total.",
    "Stream-to-table join": "Adding what a table knows to every event of a stream, such as a shop's name to a payment.",
}

STRIPS = ["Monitoring"]
BEFORE = {
    "phones": "sender: Avro, a registered schema",
    "transport": "Kafka, and a dead-letter queue",
    "processor": "three readers: one call to the store per transaction",
    "store": "Postgres, and a table of ids",
    "dashboard": "Grafana",
}
AFTER = {
    "phones": "sender: Avro, a registered schema",
    "transport": "Kafka, and a dead-letter queue",
    "processor": "one Spark job: event time, a watermark, state",
    "store": "Postgres: totals, once per batch",
    "dashboard": "Grafana",
}

LEARNED = [
    [
        "Count by event time.",
        "The minute a payment happened, not the minute it reached us. The phone four minutes offline is in its own minutes again.",
    ],
    [
        "A watermark decides how long to wait.",
        "The latest event time seen, less five minutes. What is later than that is dropped: the price of every number being final in time.",
    ],
    [
        "State is the job's memory, next to the key.",
        "The ids within the watermark and the sums so far. No call to the store per transaction. The ids and the minutes are forgotten once the watermark passes them; one row per wallet is kept for good.",
    ],
    [
        "The checkpoint lets any machine carry on.",
        "Offsets and state, in object storage, after every batch. A new job started from it counts nothing twice.",
    ],
    [
        "A batch can run twice; make the write safe to repeat.",
        "Each row is set to its total, so the half written before a crash is simply written again.",
    ],
    [
        "One watermark per query, across all partitions, has two costs.",
        "One wrong clock moves it for everyone, so the contract has a clock rule. A partition that falls behind loses what is older than it.",
    ],
]

QUIZ = [
    {
        "question": "A phone was offline from 12:14 to 12:18. In which minute should its 12:14 payment be counted, and what makes that possible in a stream?",
        "answer": "In 12:14, the minute it happened: event time. In a stream, 12:14 can never be known to be complete, so the job waits a while for late events: the watermark. With a watermark of five minutes, a payment four minutes late is still counted in its own minute.",
    },
    {
        "question": "One phone's clock is two hours ahead. Why can that empty the dashboard for the rest of the day?",
        "answer": "The watermark is the latest event time seen, less five minutes. One event that says 14:10 moves it to 14:05, and every honest event after it is two hours older: late, and dropped. The fix is a rule: an event cannot happen after it was sent. Such a message is set aside, and never moves the watermark.",
    },
    {
        "question": "The job crashes while writing a batch to Postgres, after half the rows. Why is nothing counted twice when it starts again?",
        "answer": "The batch was not committed in the checkpoint, so the job runs it again, from the same offsets and the same state, and writes all its rows. Each write sets a row to its total instead of adding to it, so the rows written before the crash are written again with the same value.",
    },
]


def ms(moment) -> int:
    """A moment as milliseconds since 11:30:00, the start of the stream."""
    return round((moment - STREAM_START).total_seconds() * 1000)


def measured(milestone: int, name: str) -> dict:
    """One row of the scorecard, as it was measured. A page never measures again: it reads the file."""
    rows = json.loads(SCORECARD.read_text())["rows"]
    return next(r for r in rows if r["milestone"] == milestone and r["name"] == name)


def note_number(row: dict, pattern: str) -> str:
    """A number from a scorecard row's note, such as the tables' size inside the disk row."""
    found = re.search(pattern, row["note"])
    if not found:
        raise ValueError(
            f"The note of {row['name']} has no {pattern!r}: measure milestone {row['milestone']} again."
        )
    return found.group(1)


def backlog_size() -> str:
    """How many messages were waiting in the backlog drain: read from the scorecard, never typed."""
    return note_number(measured(4, "backlog"), r"([\d,]+) messages were in the topic")


def commit_every() -> str:
    return note_number(measured(4, "holds"), r"every (\d+)")


def crash_count() -> str:
    return re.search(r"(\d+) times", measured(4, "crash_reader")["label"]).group(1)


def stream_minutes() -> str:
    return re.search(r"for the (\d+) minutes", measured(4, "disk")["label"]).group(1)


def chunk_end(minute: str) -> str:
    """The end of five minutes of the stream that start at `minute`: when the job's watermark was read."""
    return (datetime.strptime(minute, "%H:%M") + timedelta(minutes=CHUNK_MINUTES)).strftime("%H:%M")


def plus_watermark(mark: str) -> str:
    """The newest event time the job had seen: its watermark, plus the five minutes it waits."""
    moment = datetime.strptime(mark, "%H:%M:%S") + timedelta(minutes=int(WATERMARK.split()[0]))
    return moment.strftime("%H:%M:%S")


def _when(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "")[:23])


def dropped_ids(run, extras: tuple = ("resend",)) -> set[str]:
    """The ids the job dropped as late: older than its watermark when their five minutes were read.

    Spark does not list them. The watermark of each five minutes is Spark's own, read from the
    job; the rule is Spark's. `watched` checks that these, and the set-aside ones, are exactly
    the transactions the compare script found lost.
    """
    chunks = [m for m, _ in run.watermarks]
    marks = [w for _, w in run.watermarks]
    held = {m.transaction_id for m in run.held}
    dropped = set()
    for message in stream.stream(extras):
        if message.extra == "broken":
            continue
        if message.transaction_id in held:  # sent after the five minutes of 12:45 were read
            mark = marks[chunks.index(_chunk(planted.QUIET_UNTIL)) - 1]
        else:
            i = chunks.index(_chunk(message.sent_time))
            mark = marks[i - 1] if i else None
        event = json.loads(message.text)
        if mark and _when(event["event_time"]) < _when(mark):
            dropped.add(message.transaction_id)
    return dropped


def watched(**how) -> dict:
    """One run of the stream through the Spark job, with the ids it set aside and the ids it dropped."""
    run = play(where=SPACE, **how)
    where = Space(SPACE)
    places = {(str(p), str(o)): t for t, (p, o) in run.offset_of.items()}
    aside = {
        places[(m.get("partition"), m.get("offset"))]
        for m in kafka_tools.dead_letters(where)
        if (m.get("partition"), m.get("offset")) in places
    }
    late = (
        dropped_ids(run, ("resend", "broken") if run.drill == "a-broken-message" else ("resend",))
        - aside
    )
    if (
        run.guard_clock
        and run.drill != "a-broken-message"
        and len(late) + len(aside) != run.result["lost"]
    ):
        raise RuntimeError(
            f"{run.drill}: {len(late)} dropped and {len(aside)} set aside, but {run.result['lost']} lost. The page would not tell the truth."
        )
    return {"run": run, "aside": aside, "late": late}


@lru_cache(maxsize=1)
def facts() -> dict:
    """Every run of this milestone, played once. Both pages take their numbers from here."""
    return {
        "quiet": watched(),
        "naive": watched(guard_clock=False),
        "quiet_partition": watched(drill="a-quiet-partition"),
        "stop": watched(drill="stop-the-job"),
        "crash": watched(drill="crash-a-write"),
        "broken": watched(drill="a-broken-message"),
    }


def by_id(transaction_id: str):
    return next(t for t in messages() if t.transaction_id == transaction_id)


def hms(moment) -> str:
    return moment.strftime("%H:%M:%S")


def mark_at(run, minute: str) -> str:
    """The job's watermark after the five minutes that start at `minute`, as hh:mm:ss."""
    return (dict(run.watermarks).get(minute) or "")[11:19]


# ---- A close-up is a short strip of each partition: eight cells, a marker, and some labels ----

CELLS = 8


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


def step(
    caption: str,
    tapes: list[dict],
    readers: list[str],
    shows: dict,
    dots: list | None = None,
    **more,
) -> dict:
    """One step of a close-up. `more` may hold: note, note_tone, dlq, registry, flash, ids, late, checkpoint, watermark."""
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


def lanes(
    tones: dict[int, str], head: int = CELLS, labels: dict[int, str] | None = None, lane: int = 1
) -> list[dict]:
    return [tape(tones, head, labels if p == lane else None) for p in range(3)]


RUNNING = ["running"] * 3
GOOD = {s: "good" for s in range(8)}


# ---- What milestone 4 still got wrong ----


def late_steps() -> list[dict]:
    wrong = measured(4, "wrong_minute")["value"]
    return [
        step(
            "Wallet W031's phone has no signal from 12:14:10 to 12:18:21. Three payments happen: at 12:14, 12:15 and 12:17. They wait on the phone.",
            lanes(
                {0: "good", 1: "good", 2: "wait", 3: "wait", 4: "wait"},
                2,
                {3: "waiting on the phone"},
            ),
            RUNNING,
            shows("Payments waiting on W031's phone", "3", "12:14, 12:15 and 12:17", ""),
        ),
        step(
            "At 12:18 the phone sends all three. Milestone 4's reader adds each one to the minute it arrived in: 12:18.",
            lanes({0: "good", 1: "good", 2: "bad", 3: "bad", 4: "bad"}, 5, {4: "all in 12:18"}),
            RUNNING,
            shows(
                "Minute 12:18 on the dashboard",
                "too high",
                "and 12:14, 12:15, 12:17 too low",
                "bad",
            ),
            dots=[{"lane": 1, "bad": True}],
        ),
        step(
            f"Two phones were offline today. On every run since milestone 1, {wrong} payments are in the wrong minute. A dip and a spike that never happened. "
            "What is missing: the minute a payment happened, and a rule for how long to wait for one that is late.",
            lanes({0: "good", 1: "good", 2: "bad", 3: "bad", 4: "bad"}, 5, {4: "all in 12:18"}),
            RUNNING,
            shows(
                "Payments in the wrong minute", str(wrong), "every run, since milestone 1", "bad"
            ),
            note="we need: the minute it happened, and how long to wait",
            note_tone="bad",
        ),
    ]


def calls_steps() -> list[dict]:
    one, before = measured(4, "backlog_one"), measured(4, "backlog_one_before")
    return [
        step(
            "For every message, milestone 4's reader asks Postgres: is this id counted? Then it writes the id and the money, in one store transaction. One call to the store, for every transaction.",
            lanes({s: "good" for s in range(5)} | {5: "focus"}, 6, {5: "is it counted?"}),
            RUNNING,
            shows("Calls to the store", "one per transaction", "an id, and the money"),
            ids=True,
            flash={"lane": 1, "text": "is this id counted? ask Postgres"},
        ),
        step(
            f"With {backlog_size()} messages waiting, one reader counts {one['value']:,} a second. The same reader without the id check counts {before['value']:,}. The store is the bottleneck, and a sale day brings far more: planted case 14 is ten times the traffic.",
            lanes(GOOD),
            RUNNING,
            shows(
                f"One reader, {backlog_size()} waiting",
                f"{one['value']:,} a second",
                f"{before['value']:,} without the check",
                "bad",
            ),
            ids=True,
        ),
        step(
            "What is missing: the ids next to the key, in the job's own memory, and one write per batch instead of one call per transaction.",
            lanes(GOOD),
            RUNNING,
            shows("Calls to the store", "one per transaction", "we need fewer", "bad"),
            note="we need: the ids in the job, and a write per batch",
            note_tone="bad",
            ids=True,
        ),
    ]


def memory_steps() -> list[dict]:
    crash, disk = measured(4, "crash_reader"), measured(4, "disk")
    tables_kb = note_number(disk, r"The three tables are (\d+) kB")
    return [
        step(
            f"What a reader remembers is in two places: its place in Kafka, committed every {commit_every()}, and every id it ever counted, in a table in Postgres. When a reader crashes, it reads again what it had not committed: {crash['seen_again']} messages in milestone 4's crash drill, each one asked of the store again.",
            lanes(
                {0: "good", 1: "good", 2: "good", 3: "wait", 4: "wait", 5: "wait"},
                3,
                {4: "read again"},
            ),
            ["running", "crashed", "running"],
            shows(
                f"Met again after {crash_count()} crashes",
                str(crash["seen_again"]),
                "each one asked of the store",
                "",
            ),
        ),
        step(
            f"The table of ids never forgets: one row for every transaction, for ever. The three tables are {tables_kb} kB for {stream_minutes()} minutes. A year of a real payments company is a very large table.",
            lanes(GOOD),
            RUNNING,
            shows(
                f"The store's tables, for {stream_minutes()} minutes",
                f"{tables_kb} kB",
                "one row per id, for ever",
                "bad",
            ),
            ids=True,
        ),
        step(
            "What is missing: one memory for the job, saved with its place after every batch, somewhere any machine can read it, and that forgets what can no longer matter.",
            lanes(GOOD),
            RUNNING,
            shows("Where the reader's memory lives", "two places", "and it only grows", "bad"),
            note="we need: state, saved with the offsets, that forgets",
            note_tone="bad",
            ids=True,
        ),
    ]


# ---- The proof, and what the watermark costs ----


def proof_steps() -> list[dict]:
    f = facts()
    quiet, stop, crash = f["quiet"]["run"], f["stop"]["run"], f["crash"]["run"]
    return [
        step(
            f"W031's three payments arrive at 12:18. After the five minutes of 12:10 the job's watermark was {mark_at(quiet, '12:10')}: they are not older than it, so they are not late. Each one is added to the minute it happened. Wrong minute: {quiet.result['wrong_minute']}.",
            lanes(
                {0: "good", 1: "good", 2: "good", 3: "good", 4: "good"},
                5,
                {4: "each in its own minute"},
            ),
            RUNNING,
            shows(
                "Payments in the wrong minute",
                str(quiet.result["wrong_minute"]),
                "event time",
                "good",
            ),
            dots=[{"lane": 1}],
            note="event time, and a watermark of five minutes",
            note_tone="good",
            watermark={
                "newest": plus_watermark(mark_at(quiet, "12:10")),
                "mark": mark_at(quiet, "12:10"),
            },
        ),
        step(
            f"The app sends one payment twice, four seconds apart, with the same id. The job meets the id in its state, inside the watermark, and drops it. Nobody asks the store. Counted twice: {quiet.result['doubled']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Counted twice", str(quiet.result["doubled"]), "dropped in the job's state", "good"
            ),
            ids=True,
            flash={"lane": 1, "text": f"{stream.resent().transaction_id} again: dropped in state"},
        ),
        step(
            f"Stop the job at 12:20. Start a new one, with nothing in memory. It reads its checkpoint in the object store: the offsets of the last batch, and the state. It goes on from the next batch. Lost {stop.result['lost']}, counted twice {stop.result['doubled']}, the same as a quiet day.",
            lanes(GOOD),
            RUNNING,
            shows(
                "After a stop and a start",
                f"lost {stop.result['lost']}, twice {stop.result['doubled']}",
                "the same as a quiet day",
                "good",
            ),
            checkpoint={"lit": True, "dot": True},
            note="carried on from the checkpoint",
            note_tone="good",
        ),
        step(
            f"A write to Postgres crashes after half a batch. The batch was never committed, so it runs again and writes every row. Each write sets a row to its total, so the half written twice is the same. Counted twice: {crash.result['doubled']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Counted twice, after a crashed write",
                str(crash.result["doubled"]),
                "a write that sets the total",
                "good",
            ),
            checkpoint={"lit": True},
            note="the batch runs again; the write sets totals",
            note_tone="good",
        ),
    ]


def cost_steps() -> list[dict]:
    f = facts()
    quiet, naive, quiet_partition = (
        f["quiet"]["run"],
        f["naive"]["run"],
        f["quiet_partition"]["run"],
    )
    late = sorted(f["quiet"]["late"])
    more = f["quiet_partition"]["late"] - f["quiet"]["late"]
    return [
        step(
            f"W077's phone was offline for forty minutes. Its payments of 11:53 and 12:01 arrive at {hms(by_id('W077-0002').sent_time)[:5]}. The job's watermark is {mark_at(quiet, '12:25')}: they are older, so they are late events. The job drops them, and says nothing. Dropped: {len(late)}.",
            lanes({0: "good", 1: "good", 2: "good", 3: "bad", 4: "bad"}, 5, {4: "late: dropped"}),
            RUNNING,
            shows("Dropped past the watermark", str(len(late)), ", ".join(late), "bad"),
            late={"lane": 1, "count": len(late)},
            note="older than the watermark: dropped in silence",
            note_tone="bad",
            watermark={
                "newest": plus_watermark(mark_at(quiet, "12:25")),
                "mark": mark_at(quiet, "12:25"),
            },
        ),
        step(
            f"W102's phone clock is two hours ahead. Without a rule, the job believes it: at 12:10 the watermark jumps to {mark_at(naive, '12:10')[:5]}. Every honest payment after it is two hours older. Lost in all: {naive.result['lost']:,}.",
            lanes(
                {0: "good", 1: "bad", 2: "bad", 3: "bad", 4: "bad", 5: "bad", 6: "bad", 7: "bad"},
                8,
                {6: "all late"},
            ),
            RUNNING,
            shows(
                "Lost to one wrong clock, with no rule",
                f"{naive.result['lost']:,}",
                "the dashboard goes quiet",
                "bad",
            ),
            late={"lane": 1, "count": 4},  # dots, to show many: the number is on the step
            watermark={
                "newest": plus_watermark(mark_at(naive, "12:10")),
                "mark": mark_at(naive, "12:10"),
                "bad": True,
            },
        ),
        step(
            f"So the contract has a clock rule: an event cannot happen after it was sent. W102's {sum(quiet.set_aside.values())} messages are set aside with that reason, and never touch the watermark. They are still not counted: milestone 6.",
            lanes({0: "good", 1: "wait", 2: "good", 3: "good"}, 4, {1: "set aside"}),
            RUNNING,
            shows(
                "Set aside by the clock rule",
                str(sum(quiet.set_aside.values())),
                "the watermark stays honest",
                "good",
            ),
            dlq={
                "count": str(sum(quiet.set_aside.values())),
                "label": "set aside: a wrong clock",
                "lit": True,
                "dot": True,
                "lane": 1,
            },
        ),
        step(
            f"Partition 0 gets nothing from 12:40 to 12:50, then all of it at once. A Spark query keeps one watermark across all its partitions, and the other two partitions moved it on. Of the {len(quiet_partition.held)} held messages, {len(more)} were older than it when they arrived, and were dropped.",
            [
                tape(
                    {0: "good", 1: "good", 2: "bad", 3: "bad", 4: "bad", 5: "good"},
                    6,
                    {3: "arrived late"},
                ),
                tape(GOOD),
                tape(GOOD),
            ],
            RUNNING,
            shows(
                "Dropped from the quiet partition",
                str(len(more)),
                f"of {len(quiet_partition.held)} held back",
                "bad",
            ),
            late={"lane": 0, "count": 3},  # dots, to show many: the number is on the step
            note="one watermark: a slow partition loses its data",
            note_tone="bad",
        ),
    ]


def price_steps() -> list[dict]:
    m4, m5 = (lambda n: measured(4, n)), (lambda n: measured(5, n))
    return [
        step(
            f"A number is now a micro-batch old: a batch every {TRIGGER}, and the batch's own time. In the middle, {m5('middle')['value']} s from the tap to the store, where milestone 4 took {m4('middle')['value']} s.",
            lanes(GOOD),
            RUNNING,
            shows(
                "How old is the number, in the middle",
                f"{m5('middle')['value']} s",
                f"milestone 4: {m4('middle')['value']} s",
                "bad",
            ),
            checkpoint={"lit": False},
        ),
        step(
            f"Spark is a Java program: {m5('memory')['spark_mb']:,} MB on its own. With the object store, {m5('containers')['value']} containers and {m5('memory')['value']:,} MB in all, where milestone 4 used {m4('memory')['value']:,} MB.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Memory in all",
                f"{m5('memory')['value']:,} MB",
                f"milestone 4: {m4('memory')['value']:,} MB",
                "bad",
            ),
        ),
        step(
            f"In return, with {backlog_size()} messages waiting, the job counts {m5('backlog')['value']:,} a second, where milestone 4's three readers counted {m4('backlog')['value']:,}. No call to the store per transaction.",
            lanes(GOOD),
            RUNNING,
            shows(
                f"{backlog_size()} waiting",
                f"{m5('backlog')['value']:,} a second",
                f"milestone 4: {m4('backlog')['value']:,}",
                "good",
            ),
            checkpoint={"lit": True},
        ),
    ]


def chapters() -> list[dict]:
    lunch = {"from": ms(planted.at(12, 12)), "to": ms(planted.at(12, 22)), "speed": 3, "loop": True}
    late = facts()["quiet"]["late"]
    return [
        {
            "id": "was",
            "tone": "story",
            "scene": "m4",
            "mode": "run",
            **lunch,
            "kicker": "Where we are",
            "title": "Milestone 4 reads every message by its schema",
            "text": "This is where milestone 4 ended. Every message is Avro with a registered schema, held against a contract, and counted once. "
            "Watch 12:18: a phone that was offline sends three payments at once, and the bar of 12:18 jumps. The next three parts are what is still wrong.",
            "points": [
                "A payment is added to the minute it reaches us.",
                "Every message is one call to the store.",
                "The readers' memory is a table that only grows.",
            ],
            "words": [],
        },
        {
            "id": "late",
            "tone": "fault",
            "scene": "m4",
            "mode": "closeup",
            "kicker": "Problem 1",
            "title": "A late payment lands in the wrong minute",
            "text": "A phone without signal keeps its payments, and sends them when it can. The reader only knows when they arrived.",
            "issue": f"Payments are added to the minute they arrive in. {measured(4, 'wrong_minute')['value']} are in the wrong minute on every run.",
            "fix": "Count by event time: the minute the payment happened. Wait five minutes for late ones: the watermark. Part 6, step 1.",
            "points": [],
            "words": ["Event time", "Processing time", "Window"],
            "steps": late_steps(),
        },
        {
            "id": "calls",
            "tone": "fault",
            "scene": "m4",
            "mode": "closeup",
            "kicker": "Problem 2",
            "title": "One call to the store for every transaction",
            "text": "Counting once, milestone 3's way, asks Postgres about every single id.",
            "issue": f"Every transaction is a call to Postgres. With a backlog, one reader counts {measured(4, 'backlog_one')['value']:,} a second, where it counts {measured(4, 'backlog_one_before')['value']:,} without the check.",
            "fix": "Keep the ids in the job's own state, next to the key, and write totals once per batch. Part 6, step 2.",
            "points": [],
            "words": ["State"],
            "steps": calls_steps(),
        },
        {
            "id": "memory",
            "tone": "fault",
            "scene": "m4",
            "mode": "closeup",
            "kicker": "Problem 3",
            "title": "The readers' memory only grows, and lives in two places",
            "text": "A reader's place is in Kafka, its ids are in Postgres, and nothing ties the two together.",
            "issue": "A crashed reader reads again what it had not committed, and asks the store about each message. The table of ids never forgets.",
            "fix": "State saved with the offsets around every batch, in object storage. The ids and the minutes are forgotten once the watermark has passed them; one row per wallet is kept. Part 6, step 3.",
            "points": [],
            "words": ["Checkpoint"],
            "steps": memory_steps(),
        },
        {
            "id": "spark",
            "tone": "fix",
            "scene": "m5",
            "mode": "run",
            **lunch,
            "kicker": "So: Spark",
            "title": "One Spark job, on event time",
            "text": "The three problems ask for three things. The minute a payment happened, and a rule for how long to wait. The ids in the job, not in the store. "
            "And one memory, saved with the job's place. Watch the same lunchtime: 12:18 no longer jumps, and the three late payments raise their own minutes.",
            "points": [
                f"One Spark Structured Streaming job reads the topic in micro-batches, one every {TRIGGER}.",
                f"It counts by event time, and waits for late payments: the watermark, the latest event time seen less {WATERMARK}.",
                "It drops a repeated id in its state, and writes each changed row with its total, once per batch.",
                "After every batch it saves its offsets and its state to a checkpoint in the object store.",
            ],
            "words": ["Watermark", "Micro-batch", "Output mode", "Idempotent write"],
        },
        {
            "id": "proof",
            "tone": "fix",
            "scene": "m5",
            "mode": "closeup",
            "kicker": "The proof",
            "title": "The three problems, on the Spark job",
            "text": "Each problem, played again on this milestone's job, and measured.",
            "points": [],
            "words": [],
            "steps": proof_steps(),
        },
        {
            "id": "late_cost",
            "tone": "fault",
            "scene": "m5",
            "mode": "closeup",
            "kicker": "What the watermark costs",
            "title": "Too late is dropped, and one clock can move time",
            "text": "A watermark makes every minute final in time. What is later than it is dropped, and nobody is told.",
            "issue": f"{len(late)} payments forty minutes late are dropped in silence. One wrong clock, with no rule: {facts()['naive']['run'].result['lost']:,} lost in all. A partition that falls behind loses its late messages.",
            "fix": "The clock rule sets a wrong clock aside. Keeping late events, and a watermark per partition, is milestone 6.",
            "points": [],
            "words": ["Late event"],
            "steps": cost_steps(),
        },
        {
            "id": "price",
            "tone": "fault",
            "scene": "m5",
            "mode": "closeup",
            "kicker": "The price",
            "title": "What Spark costs",
            "text": "Correct minutes, and a faster backlog. Paid for in seconds and in memory.",
            "issue": "A number is a micro-batch old. Spark is a large Java program, and the checkpoints need an object store.",
            "fix": "Not fixed: it is the price. Milestone 6 handles one event at a time.",
            "points": [],
            "words": [],
            "steps": price_steps(),
        },
    ]


# How much freshness may move and still be "about the same".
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
    """What milestone 5 changed: milestone 4 next to milestone 5, measured."""
    one = lambda name: measured(4, name)  # noqa: E731
    two = lambda name: measured(5, name)  # noqa: E731
    f = facts()
    quiet = f["quiet"]["run"]
    gap = two("middle")["value"] - one("middle")["value"]
    return [
        {
            "ask": "How many payments are in the wrong minute?",
            "before": str(one("wrong_minute")["value"]),
            "after": str(quiet.result["wrong_minute"]),
            "verdict": _verdict(one("wrong_minute")["value"], quiet.result["wrong_minute"]),
            "problem": "Added to the minute a message arrived in (part 2).",
            "fix": "Event time, and a watermark of five minutes.",
        },
        {
            "ask": "On a quiet day, how many are lost?",
            "before": str(one("lost")["value"]),
            "after": str(quiet.result["lost"]),
            "verdict": _verdict(one("lost")["value"], quiet.result["lost"]),
            "problem": f"Nothing was dropped: the {len(f['quiet']['late'])} payments forty minutes late were counted, in the wrong minute.",
            "fix": f"{len(f['quiet']['late'])} payments forty minutes late are dropped past the watermark, and {sum(quiet.set_aside.values())} messages of a wrong clock are set aside (part 7).",
        },
        {
            "ask": "Counted twice, on a quiet day?",
            "before": str(one("doubled")["value"]),
            "after": str(quiet.result["doubled"]),
            "verdict": _verdict(one("doubled")["value"], quiet.result["doubled"]),
            "problem": "The repeated payment's id was found in the store's table of ids.",
            "fix": "It is found in the job's state. Nobody asks the store.",
        },
        {
            "ask": "Calls to the store",
            "before": "one per transaction",
            "after": "one write per batch",
            "verdict": {"word": "better", "tone": "good"},
            "problem": "Is this id counted? Then the id and the money (part 3).",
            "fix": "The changed rows of a batch, each set to its total.",
        },
        {
            "ask": "Stop the processor, start it again: counted twice",
            "before": str(one("stop_reader")["doubled"]),
            "after": str(two("stop_job")["doubled"]),
            "verdict": _verdict(one("stop_reader")["doubled"], two("stop_job")["doubled"]),
            "problem": f"Kafka kept what the readers missed; the store knew every id. Lost {one('stop_reader')['lost']}, as on milestone 4's quiet day.",
            "fix": f"A new job carried on from its checkpoint in the object store: the offsets, and the state. Lost {two('stop_job')['lost']}, as on milestone 5's quiet day.",
        },
        {
            "ask": "How old is the number?",
            "before": f"half within {one('middle')['value']} s",
            "after": f"half within {two('middle')['value']} s",
            "verdict": {"word": "about the same", "tone": "same"}
            if abs(gap) <= ABOUT_THE_SAME_SECONDS
            else _verdict(one("middle")["value"], two("middle")["value"]),
            "problem": "Counted as each message arrived.",
            "fix": f"Counted in micro-batches, one every {TRIGGER}: {gap:+.2f} s in the middle.",
        },
        {
            "ask": f"{backlog_size()} messages wait. How fast are they counted?",
            "before": f"{one('backlog')['value']:,} a second",
            "after": f"{two('backlog')['value']:,} a second",
            "verdict": {"word": "better", "tone": "good"}
            if two("backlog")["value"] > one("backlog")["value"]
            else {"word": "worse: the price", "tone": "bad"},
            "problem": "Three readers, one call to the store per transaction.",
            "fix": "One Spark job with three workers, one write per batch. Measured on the same laptop.",
        },
        {
            "ask": "What does it run?",
            "before": f"{one('containers')['value']} containers, {one('memory')['value']:,} MB",
            "after": f"{two('containers')['value']} containers, {two('memory')['value']:,} MB",
            "verdict": _verdict(one("memory")["value"], two("memory")["value"]),
            "problem": "Two brokers, Postgres, Grafana, the registry, and three readers.",
            "fix": "And the object store, and Spark: one Java program.",
        },
        {
            "ask": "What must the person on call check?",
            "before": f"{one('on_call')['value']} things",
            "after": f"{two('on_call')['value']} things",
            "verdict": _verdict(one("on_call")["value"], two("on_call")["value"]),
            "problem": "The brokers, the readers, the lag, the store, the dead-letter queue, the registry.",
            "fix": "The readers and their lag become: is the Spark job running, with its three queries, and does a batch take longer than the trigger? Also: how far behind is the watermark? Is the checkpoint written? Is the state growing?",
        },
        {
            "ask": "How much code of our own?",
            "before": f"{one('lines')['value']} lines",
            "after": f"{two('lines')['value']} lines",
            "verdict": _verdict(one("lines")["value"], two("lines")["value"]),
            "problem": "Count once, retry, set aside, replay, the schemas and the contract.",
            "fix": "Spark does the reading, the state and the checkpoint. A failed write stops the job, and it is started again from its checkpoint. The job, and its two programs on real time.",
        },
    ]


STATUS = {"counted": 0, "set aside": 1, "dropped": 2}


@lru_cache(maxsize=1)
def _built() -> str:
    f = facts()
    names = sorted(MERCHANTS)
    categories = ["", "cafe", "groceries", "pharmacy", "restaurant", "transport"]
    quiet = f["quiet"]
    partition_of = quiet["run"].partition_of

    def status(t) -> int:
        return (
            STATUS["set aside"]
            if t.transaction_id in quiet["aside"]
            else STATUS["dropped"]
            if t.transaction_id in quiet["late"]
            else STATUS["counted"]
        )

    data = {
        "milestone": 5,
        "of": 7,
        "title": "Time",
        "lede": "Milestone 4 reads every message by its schema and counts it once, in the minute it arrives. This page plays a lunchtime on it, and shows what is still wrong: "
        "a late payment in the wrong minute, one call to the store per transaction, and a memory that only grows. Then one Spark job on event time, and what it costs.",
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "scenes": {
            "m4": {
                "kind": "kafka",
                "shared": False,
                "lanes": 3,
                "sender": "send, Avro v2",
                "transport": "Kafka + registry",
                "processor": "read by schema",
                "store": "Postgres + ids",
                "reader_lines": [
                    "1 schema, contract",
                    "2 count, once",
                    f"3 commit, every {commit_every()}",
                ],
                "parts": ["registry", "dlq", "ids"],
                "dlq": "0",
                "registry": [[1, "ok"], [2, "ok"]],
            },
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
                "twice": str(f["quiet"]["run"].result["doubled"]),
                "batch_ms": int(TRIGGER.split()[0]) * 1000,
                "watermark_ms": int(WATERMARK.split()[0]) * 60 * 1000,
            },
        },  # fmt: skip
        "categories": categories,
        "merchants": [""] + [MERCHANTS[m][0] for m in names],
        # One row per message, in the order it was sent: id, kind, cents, category, merchant,
        # sent (ms after 11:30), happened (ms after 11:30), partition, and what the Spark job did with it:
        # 0 counted, 1 set aside by the clock rule, 2 dropped past the watermark.
        "events": [
            [
                t.transaction_id,
                t.kind[0],
                t.amount_cents,
                categories.index(t.merchant_category),
                names.index(t.merchant_id) + 1 if t.merchant_id else 0,
                ms(t.sent_time),
                ms(t.happened_at),
                partition_of[t.transaction_id],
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
    return json.dumps(data)


def build() -> dict:
    return json.loads(_built())


def _tests() -> int:
    """How many tests this milestone has. Asked from pytest, not counted by hand."""
    listed = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q"],
        cwd=MILESTONE_DIR,
        capture_output=True,
        text=True,
    ).stdout
    found = re.search(r"(\d+) tests? collected", listed)
    return int(found.group(1)) if found else 0


def build_recap(tests: int | None = None) -> dict:
    f = facts()
    quiet, naive, quiet_partition = (
        f["quiet"]["run"],
        f["naive"]["run"],
        f["quiet_partition"]["run"],
    )
    m4 = lambda n: measured(4, n)  # noqa: E731
    runs = [
        {
            "what": "Milestone 4: three readers, minute of arrival",
            "drill": "A quiet day",
            "lost": m4("lost")["value"],
            "doubled": m4("doubled")["value"],
            "wrong_minute": m4("wrong_minute")["value"],
            "set_aside": None,  # not measured on milestone 4's quiet day
            "bad": True,
        }
    ]
    for name, what, drill, good in (
        ("quiet", "One Spark job, event time", "A quiet day", True),
        ("naive", "The same, with no clock rule", "One phone's clock two hours ahead", False),
        (
            "quiet_partition",
            "One Spark job, event time",
            "Partition 0 quiet for ten minutes",
            False,
        ),
        (
            "stop",
            "One Spark job, event time",
            "Stopped at 12:20, started from the checkpoint",
            True,
        ),
        ("crash", "One Spark job, event time", "A write crashes half way", True),
        ("broken", "One Spark job, event time", "A cut-off message", True),
    ):
        run = f[name]["run"]
        runs.append(
            {
                "what": what,
                "drill": drill,
                "lost": run.result["lost"],
                "doubled": run.result["doubled"],
                "wrong_minute": run.result["wrong_minute"],
                "set_aside": sum(run.set_aside.values()),
                "good": good,
            }
        )
    notebooks = len(list((MILESTONE_DIR / "notebooks").glob("0*.ipynb")))
    return {
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "problems": [
            {
                "title": "A late payment lands in the wrong minute",
                "before": f"{m4('wrong_minute')['value']} in the wrong minute",
                "need": "The minute it happened, and how long to wait",
                "word": "Event time, watermark",
                "after": f"wrong minute {quiet.result['wrong_minute']}",
            },
            {
                "title": "One call to the store per transaction",
                "before": f"one reader: {m4('backlog_one')['value']:,} a second",
                "need": "The ids in the job, a write per batch",
                "word": "State, idempotent write",
                "after": f"the job: {measured(5, 'backlog')['value']:,} a second",
            },
            {
                "title": "A memory that only grows, in two places",
                "before": "ids in Postgres, for ever",
                "need": "State saved with the offsets, that forgets",
                "word": "Checkpoint",
                "after": f"stopped and started: counted twice {f['stop']['run'].result['doubled']}",
            },
        ],
        "watermark": {
            "delay": WATERMARK,
            "marks": [
                {"minute": chunk_end(m), "mark": (w or "")[11:19]} for m, w in quiet.watermarks
            ],
        },
        "costs": [
            {
                "what": "Forty minutes late (planted case 11)",
                "result": f"{len(f['quiet']['late'])} dropped in silence",
                "good": False,
            },
            {
                "what": "A clock two hours ahead, no rule (planted case 13)",
                "result": f"{naive.result['lost']:,} lost in all: the watermark jumped to {mark_at(naive, '12:10')[:5]}",
                "good": False,
            },
            {
                "what": "A clock two hours ahead, with the clock rule",
                "result": f"{sum(quiet.set_aside.values())} set aside, the rest counted",
                "good": True,
            },
            {
                "what": "Partition 0 quiet for ten minutes (planted case 12)",
                "result": f"{len(f['quiet_partition']['late'] - f['quiet']['late'])} of {len(quiet_partition.held)} held messages dropped",
                "good": False,
            },
        ],
        "runs": runs,
        "late": len(f["quiet"]["late"]),
        "trigger": TRIGGER,
        "scene_text": {
            "before": {
                "aria": "Milestone 4's pipeline: phones, a sender that registers its schema and writes Avro, Kafka, decode and contract gates with the dead-letter queue, three readers, the count-once store of ids, the store",
                "note": "every message in a registered schema",
                "bad": False,
                "sender": "send, Avro v2",
                "reader": [
                    "1 schema, contract",
                    "2 count, once",
                    f"3 commit, every {commit_every()}",
                ],
                "store": "Postgres + ids",
            },
            "after": {
                "aria": "Phones, the sender with the schema registry and Avro, Kafka, one Spark job with contract and clock gates and three workers, its state, a checkpoint in the object store, the dead-letter queue, the store of totals",
                "note": "the job keeps its own place",
                "bad": False,
                "sender": "send, Avro v2",
                "reader": ["1 event time", "2 drop repeats", "3 sum, per batch"],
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
            "drills": len(
                [
                    r
                    for r in json.loads(SCORECARD.read_text())["rows"]
                    if r["milestone"] == 5 and r["factor"] == "survives"
                ]
            ),
            "planted_cases_fixed": len(
                [c for c in json.loads(PLANTED.read_text())["cases"] if c["fixed_in"] == 5]
            ),
            "words": len(WORDS),
        },
    }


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
