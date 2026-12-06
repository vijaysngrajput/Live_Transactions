"""Build the numbers shown on milestone_7_flow.html and milestone_7_recap.html.

The pages must never show a number typed by hand. This script plays the fixed stream once through
this milestone's live job, a quiet day, to know what it did with every message and which alert it
raised. Every drill, the serving measurements and milestone 6's numbers are read from the
scorecard, where each was measured on the real cluster.

    uv run python -m marigold_pipeline.flow_data          write the pages' data
    uv run python -m marigold_pipeline.flow_data --check  fail if a page is out of date

It needs the m7 containers: docker compose --profile m7 up -d. It never touches the space `m7`.
"""

import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

from compare import tables
from generator import planted
from generator.catalog import MERCHANTS, STREAM_START
from generator.generate import messages
from marigold_pipeline import serving
from marigold_pipeline.alerts import against_key
from marigold_pipeline.config import (
    ALLOWED_LATENESS_HOURS,
    BEHIND_ALERT_SECONDS,
    CHECKPOINT_SECONDS,
    COPIES,
    FRESH_PROMISE_SECONDS,
    HOT_MERCHANT,
    KAFKA,
    MILESTONE_DIR,
    MORE_PARTITIONS,
    PARALLELISM,
    PARTITIONS,
    PROJECT_DIR,
    SALE_FROM,
    SALE_TIMES,
    SALE_UNTIL,
    SPEND_LIMIT_CENTS,
    SPEND_WINDOW_MINUTES,
    STOPPED_SECONDS,
    STORE,
    WATERMARK_MINUTES,
    Space,
)
from marigold_pipeline.monitor import EVERY_SECONDS
from marigold_pipeline.pipeline import play

PAGE = MILESTONE_DIR / "milestone_7_flow.html"
RECAP_PAGE = MILESTONE_DIR / "milestone_7_recap.html"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
PLANTED = PROJECT_DIR / "answer_key" / "planted_cases.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)
SPACE = "m7_pages"
# The quiet day the pages and the tests read: fifty times real speed, ninety minutes in under two. The pages
# use only what event time decides (the alerts, the late events, the clocks corrected, the partitions), the
# same at thirty times; the lab and `play` keep to thirty, and the latency is measured on its own.
QUIET_SPEED = 50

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
WAS_WRONG = "It has only run on one laptop, on a quiet day and its drills. Nobody is told when it falls behind, and nobody has seen ten times the traffic or one merchant that takes most of it."
STILL_WRONG = "Nothing, within this project. A warehouse and its models, and data quality gates on the batch side, belong to other projects, named in the README."
NEXT = "the comparison page: the same pipeline on Kinesis, on a local emulator, side by side with Kafka."

WORDS = {
    "Serving store": "A store built for reads that scan many rows, kept by the same job beside the store of record. Here, ClickHouse.",
    "Pre-added table": "A small table the job keeps added up as events arrive, so a read never adds up the raw events.",
    "Freshness promise": f"How old the newest number on the board may be, said as a number, and watched. Here: under {SAY[FRESH_PROMISE_SECONDS]} seconds, with an alert past it.",
    "Lag": "How far the job is behind what has been sent: in messages, or in seconds of the stream.",
    "Alert": "A message to a person when a number crosses its line, with what fell behind and what to do.",
    "Hot key": "One key that takes most of the traffic, so one parallel copy does most of the work.",
    "Skew": "Work spread unevenly between the parallel copies, because the keys are.",
    "Replay": "Reading the log again from the start, through fixed code, to rebuild the results.",
    "Backfill": "Running the pipeline over events from the past, to fill in results that were missing or wrong.",
    "Lambda and Kappa": "Lambda: a fast stream and a slow batch path, side by side. Kappa: one stream path, replayed to repair.",
    "Capacity": "How much the pipeline can take before it falls behind, measured, and what more of it would cost.",
}

STRIPS: list[str] = []
BEFORE = {
    "phones": "sender: Avro, a registered schema",
    "transport": "Kafka, and a dead-letter queue",
    "processor": "one Flink job",
    "store": "Postgres: totals, late events",
    "dashboard": "Grafana",
}
AFTER = {
    "phones": "sender: Avro, a registered schema",
    "transport": "Kafka, and a dead-letter queue",
    "processor": "one Flink job, and the spend alert",
    "store": "Postgres, and ClickHouse to serve",
    "dashboard": "Grafana: money, and the pipeline's health",
}

LEARNED = [
    [
        "A dashboard reads a pre-added table.",
        "Never the raw events. The job keeps the table added up; the board asks it one small question.",
    ],
    [
        "Freshness is a promise, with a number, and someone watches it.",
        "Lag and how far behind, on a board, and an alert that says what fell behind and what to do.",
    ],
    [
        "A hot key is found in the work of each copy, not in the partitions.",
        "The wallet keeps the partitions even; the sale's minutes of one category are a few keys, and each one takes nearly all of its minute's work, on its own copy.",
    ],
    [
        "Adding partitions moves keys.",
        "A wallet's next messages go to a new partition, and its order is kept only within each.",
    ],
    [
        "A bug is repaired by replaying the log through the fixed code.",
        "Every write sets a total, so the replay overwrites every wrong row, and the result is held against the key.",
    ],
    [
        "A second, slower path is a check, at a price.",
        "The nightly batch total uses its own code; when it and the stream disagree, one is wrong.",
    ],
]

QUIZ = [
    {
        "question": "Two hundred people open the dashboard at once on a sale day. What should each of them read?",
        "answer": "A small pre-added table, kept up to date by the job. Never the raw events: adding them up again for every reader is slow, and slower each day as they grow. The measurements on this page put the two side by side, in Postgres and in ClickHouse: ClickHouse scans the raw events far faster, and Postgres reads the small table faster.",
    },
    {
        "question": "The dashboard shows a number. How do you know it is not old?",
        "answer": "You watch it: a monitor measures how far the job is behind the newest message, in the stream's own time, and an alert fires past a minute, with what fell behind and what to do. A quiet minute at night stops both clocks, so it does not fire.",
    },
    {
        "question": "A release counted every refund twice for a day. How do you repair it, and prove it?",
        "answer": "Fix the code. Start the fixed job with no checkpoint, so it reads the whole log again from the start. Each write sets a total, so every wrong row is written again with the right value. Then hold the result against the answer key, and against the nightly batch total, which never had the bug.",
    },
]


SALE = f"{SALE_FROM[11:16]} to {SALE_UNTIL[11:16]}"
SALE_MINUTES = int(
    (datetime.fromisoformat(SALE_UNTIL) - datetime.fromisoformat(SALE_FROM)).total_seconds() // 60
)
# the stream's length, from its first moment to its last message sent, in whole minutes
DAY_MINUTES = -int(-max(t.sent_time - STREAM_START for t in messages()).total_seconds() // 60)


def both_equal() -> bool:
    """The quiet day equals the answer key in Postgres and in ClickHouse: read from the scorecard."""
    return all(
        measured(7, n)["value"] == 0 and measured(7, n)["served"] == 0
        for n in ("lost", "doubled", "wrong_minute")
    )


def ms(moment) -> int:
    return round((moment - STREAM_START).total_seconds() * 1000)


def measured(milestone: int, name: str) -> dict:
    rows = json.loads(SCORECARD.read_text())["rows"]
    return next(r for r in rows if r["milestone"] == milestone and r["name"] == name)


def money(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def hms(ms_epoch: int) -> str:
    return datetime.fromtimestamp(ms_epoch / 1000, timezone.utc).strftime("%H:%M:%S")


_QUIET: list = []


def quiet(sent=lambda message: None):
    """The quiet day, played once and kept: `sent` is told of every message, on the one play."""
    if not _QUIET:
        _QUIET.append(play(where=SPACE, speed=QUIET_SPEED, sent=sent))
    return _QUIET[0]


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


# ---- What milestone 6 had not shown ----


def serve_steps() -> list[dict]:
    raw = measured(7, "serve_raw")
    return [
        step(
            f"The board's own question is answered by the pre-added table the job keeps, as since milestone 2. A new question, by merchant or by hour, has no table: it adds up the raw events. With {raw['raw_rows']:,} raw events in Postgres, one read of one minute takes {raw['value']} ms.",
            lanes(GOOD),
            RUNNING,
            shows(
                "One read, from the raw events",
                f"{raw['value']} ms",
                f"{raw['raw_rows']:,} rows, Postgres",
                "bad",
            ),
        ),
        step(
            "And every day adds more raw events: such a read only gets slower, on the store the job writes to. What is missing: a store built to scan many rows, kept by the same job.",
            lanes(GOOD),
            RUNNING,
            shows("A read that grows with the data", "every day slower", "raw events", "bad"),
            note="we need: a serving store, built to scan",
            note_tone="bad",
        ),
    ]


def watch_steps() -> list[dict]:
    behind = measured(7, "falls_behind")
    return [
        step(
            "Milestone 6's job has no one watching it. If it falls behind, the board still shows its newest number, old, as if it were new.",
            lanes(GOOD),
            RUNNING,
            shows("Who is told when it falls behind", "nobody", "milestone 6", "bad"),
        ),
        step(
            f"Stop the job for {STOPPED_SECONDS} seconds while the phones keep sending, as a bad release or a lost machine would: it is {behind['most_behind']:,.0f} seconds of the stream behind. What is missing: a board of the pipeline's health, and an alert that says what fell behind and what to do.",
            lanes({0: "good", 1: "wait", 2: "wait", 3: "wait"}, 1, {2: "behind"}),
            RUNNING,
            shows(
                "Behind, with the job stopped",
                f"{behind['most_behind']:,.0f} s",
                "of the stream, and nobody told",
                "bad",
            ),
            note="we need: watch lag and freshness, and alert",
            note_tone="bad",
        ),
    ]


def load_steps() -> list[dict]:
    sale = measured(7, "sale_day")
    share = round(100 * sale["busiest"] / sale["records"]) if sale["records"] else 0
    hot = max(sale["hot_work"], key=lambda w: w["key"])  # the busier of the hot keys
    return [
        step(
            f"Sale day, {SALE}: {SAY[SALE_TIMES]} times the traffic, and the extra payments all at one merchant, {HOT_MERCHANT[0]} (planted cases 14 and 15).",
            lanes({s: "focus" for s in range(8)}, 8, {6: f"{SAY[SALE_TIMES]} times"}),
            RUNNING,
            shows(f"Traffic from {SALE}", f"{SAY[SALE_TIMES]} times", "one hot merchant", "bad"),
        ),
        step(
            f"The partitions stay even: their key is the wallet. But money per minute is keyed by minute and category, and the sale is {SAY[SALE_MINUTES]} minutes of one category: {SAY[len(sale['hot_keys'])]} keys, each on one copy. "
            + " ".join(
                f"In {w['minute']}, {w['key']} of the minute's {w['minute_payments']} payments were that one key."
                for w in sale["hot_work"]
            )
            + f" Over the whole day it is {SAY[SALE_MINUTES]} minutes of {DAY_MINUTES}: the busiest copy did {share}% of all its work, {sale['quiet_share']}% on a quiet day.",
            lanes({s: "focus" for s in range(8)}, 8, {6: "kept even"}),
            RUNNING,
            shows(
                f"One key's share of {hot['minute']}",
                f"{round(100 * hot['key'] / hot['minute_payments'])}%",
                f"{hot['key']} of {hot['minute_payments']} payments, on one copy",
                "bad",
            ),
            note="we need: find the hot key, and know what adding partitions does",
            note_tone="bad",
        ),
    ]


def bug_steps() -> list[dict]:
    bug = measured(7, "refund_bug")
    return [
        step(
            "A release ships a bug: every refund is given back twice (planted case 16). Every customer who had a refund now has too much.",
            lanes({0: "good", 1: "bad", 2: "good", 3: "bad"}, 4, {3: "refund x2"}),
            RUNNING,
            shows("A refund", "given back twice", "the bug", "bad"),
        ),
        step(
            f"By the end of the day, {bug['wrong_before']} wallets are wrong. What is missing: a repair that is proven, not a hand edit of the store.",
            lanes({0: "good", 1: "bad", 2: "good", 3: "bad"}, 4, {3: "refund x2"}),
            RUNNING,
            shows("Wallets wrong after the bug", str(bug["wrong_before"]), "a day of them", "bad"),
            note="we need: fix, replay the log, prove it",
            note_tone="bad",
        ),
    ]


# ---- The proof ----


def proof_steps() -> list[dict]:
    run = quiet()
    raised = against_key(run.alerts)
    alert = raised["made"][0] if raised["made"] else None
    raw, added = measured(7, "serve_raw"), measured(7, "serve_added")
    sale, grown, bug, batch = (
        measured(7, "sale_day"),
        measured(7, "add_partitions"),
        measured(7, "refund_bug"),
        measured(7, "batch_total"),
    )
    behind = measured(7, "falls_behind")
    first = [
        step(
            f"The spend alert: the wallet's payments of the last {SPEND_WINDOW_MINUTES} minutes, in its keyed state. {alert['wallet_id']} passes {money(SPEND_LIMIT_CENTS)} at {alert['at'][11:19]}: {len(raised['made'])} alert{'s' if len(raised['made']) != 1 else ''}, {money(alert['spent_cents'])}, "
            + ("as the answer key says." if raised["equal"] else "and the answer key differs.")
            + f" W059, just under the limit, raises {sum(a['wallet_id'] == 'W059' for a in run.alerts) or 'none'}."
            if alert
            else "The spend alert raised nothing.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Spend alerts, against the answer key",
                "equal" if raised["equal"] else "differ",
                f"{len(raised['made'])} raised",
                "good" if raised["equal"] else "bad",
            ),
            alert=True,
        ),
        step(
            f"The pre-added table, read from ClickHouse: {added['clickhouse']} ms, where Postgres takes {added['value']} ms; the raw events, {raw['raw_rows']:,} rows: {raw['value']} ms in Postgres, {raw['clickhouse']} ms in ClickHouse. "
            + (
                "Both stores equal the answer key."
                if both_equal()
                else "The stores differ from the answer key: see the scorecard."
            ),
            lanes(GOOD),
            RUNNING,
            shows(
                "One read, pre-added, in ClickHouse",
                f"{added['clickhouse']} ms",
                f"raw, Postgres: {raw['value']} ms",
                "good",
            ),
            serving={"lit": True},
        ),
        step(
            f"The job stopped for {STOPPED_SECONDS} seconds: {behind['most_behind']:,.0f} seconds of the stream behind, and the alert {behind['value']}, its text saying what fell behind and what to do. "
            f"Sale day: {sale['value']}; at its worst moment {sale['most_behind']:.0f} seconds behind, so the alert "
            + ("stayed quiet, as it should." if not sale["alert_fired"] else "fired too."),
            lanes({s: "focus" for s in range(8)}, 8, {6: "watched"}),
            RUNNING,
            shows(
                "The alert, with the job stopped",
                behind["value"],
                f"sale day: {sale['value']}",
                "good" if behind["alert_fired"] and behind["alert_cleared"] else "bad",
            ),
            health={"lit": True, "alert": bool(behind["alert_fired"])},
        ),
        step(
            f"{SAY[PARTITIONS].capitalize()} partitions became {SAY[MORE_PARTITIONS]} while it ran: {grown['value']} wallets moved, their order kept within each partition only. Lost {grown['lost']}, counted twice {grown['doubled']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Wallets moved to a new partition",
                str(grown["value"]),
                "order: per partition only",
                "",
            ),
        ),
        step(
            f"The bug, repaired: the fixed job read the whole log again in {bug['seconds']} s. Every write set a total. Wrong wallets: {bug['wrong_before']}, then {bug['wrong_after']}; "
            + (
                "equal to the answer key, in both stores."
                if bug["equal_after"]
                else "not equal to the answer key."
            )
            + f" The nightly batch total, with its own code, agrees: {batch['value']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Wrong wallets after the replay",
                str(bug["wrong_after"]),
                f"replayed in {bug['seconds']} s",
                "good" if bug["equal_after"] else "bad",
            ),
            batch={"lit": True},
        ),
    ]
    return first


def price_steps() -> list[dict]:
    m6, m7 = (lambda n: measured(6, n)), (lambda n: measured(7, n))
    return [
        step(
            f"{SAY[m7('containers')['value'] - m6('containers')['value']].capitalize()} more container, ClickHouse: {m7('containers')['value']} in all, {m7('memory')['value']:,} MB.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Memory in all",
                f"{m7('memory')['value']:,} MB",
                f"milestone 6: {m6('memory')['value']:,} MB",
                "bad",
            ),
        ),
        step(
            f"Every payment is now written to two stores: with a backlog, {m7('backlog')['value']:,} a second, where milestone 6 counted {m6('backlog')['value']:,}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "A backlog, counted",
                f"{m7('backlog')['value']:,} a second",
                f"milestone 6: {m6('backlog')['value']:,}",
                "bad",
            ),
        ),
        step(
            f"And more to keep: two boards, an alert, a nightly batch. Things on-call must check: {m7('on_call')['value']}.",
            lanes(GOOD),
            RUNNING,
            shows(
                "Things on-call must check",
                str(m7("on_call")["value"]),
                f"milestone 6: {m6('on_call')['value']}",
                "bad",
            ),
        ),
    ]


@lru_cache(maxsize=1)
def newest_minute() -> tuple[str, int, bool]:
    """The quiet run's newest minute on the board: every category added up, and whether ClickHouse says the same."""
    quiet()
    found = tables.read_postgres(STORE, Space(SPACE).schema)["money_per_minute"]
    served = serving.read(Space(SPACE))["money_per_minute"]
    newest = max(minute for minute, _ in found)
    cents = sum(v["amount_cents"] for (minute, _), v in found.items() if minute == newest)
    same = cents == sum(v["amount_cents"] for (minute, _), v in served.items() if minute == newest)
    return newest, cents, same


def answer() -> dict:
    """The payments lead's question, answered with evidence: from the scorecard and the quiet run."""
    m7 = lambda n: measured(7, n)  # noqa: E731
    minute, cents, same = newest_minute()
    return {
        "how_much": f"{money(cents)} in {minute[-5:]}, the newest minute, every category added up"
        + ("; ClickHouse says the same" if same else "; ClickHouse does not say the same"),
        "how_old": f"{m7('middle')['value']} s in the middle",
        "trust": f"lost {m7('lost')['value']}, counted twice {m7('doubled')['value']}, wrong minute {m7('wrong_minute')['value']}: "
        + (
            "equal to the answer key, in Postgres and in ClickHouse"
            if both_equal()
            else "not equal to the answer key in both stores: see the scorecard"
        ),
    }


def chapters() -> list[dict]:
    ALERT = (against_key(quiet().alerts)["made"] or [None])[0]  # noqa: N806 - the quiet day's one spend alert
    lunch = {"from": ms(planted.at(12, 34)), "to": ms(planted.at(12, 44)), "speed": 3, "loop": True}
    return [
        {
            "id": "was",
            "tone": "story",
            "scene": "m6",
            "mode": "run",
            **lunch,
            "kicker": "Where we are",
            "title": "Milestone 6 counts every transaction, one event at a time",
            "text": "This is where milestone 6 ended: nothing lost on a quiet day, late payments kept, a wallet that never looks below zero. It has only run on one laptop, on a quiet day. The next four parts are what a live system must also do.",
            "points": [
                "Many people read the board at once.",
                "Somebody must be told when it falls behind.",
                "A sale day, with one hot merchant.",
                "Our own bug, repaired with proof.",
            ],
            "words": [],
        },
        {
            "id": "serve",
            "tone": "fault",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "Problem 1",
            "title": "Every read is a query on the store",
            "text": "The board asks its question again and again, for everyone who looks.",
            "issue": "A read that adds up raw events gets slower every day.",
            "fix": "The pre-added table for the board's own question, and ClickHouse, a store built to scan many rows, for the others. Part 7, step 2.",
            "points": [],
            "words": ["Serving store", "Pre-added table"],
            "steps": serve_steps(),
        },
        {
            "id": "watch",
            "tone": "fault",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "Problem 2",
            "title": "Nobody is told when it falls behind",
            "text": "An old number looks exactly like a new one.",
            "issue": "No board shows the pipeline's own health, and no one is alerted.",
            "fix": "A monitor, a health board, and an alert past a minute of the stream behind, with what to do. Part 7, step 3.",
            "points": [],
            "words": ["Lag", "Freshness promise", "Alert"],
            "steps": watch_steps(),
        },
        {
            "id": "load",
            "tone": "fault",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "Problem 3",
            "title": "Sale day: ten times the traffic, one hot merchant",
            "text": "The busiest two minutes of the year.",
            "issue": "One minute and one category take the sale: one copy does most of the work.",
            "fix": "Find the hot key in the work of each copy; know what adding partitions does to order. Part 7, steps 3 and 4.",
            "points": [],
            "words": ["Hot key", "Skew", "Capacity"],
            "steps": load_steps(),
        },
        {
            "id": "bug",
            "tone": "fault",
            "scene": "m6",
            "mode": "closeup",
            "kicker": "Problem 4",
            "title": "Our own bug doubles refunds",
            "text": "The worst fault is the one we ship ourselves.",
            "issue": "A release gives every refund back twice; a day of balances is wrong.",
            "fix": "Fix the code, replay the whole log through it, and prove the result against the answer key and a nightly batch total. Part 7, step 5.",
            "points": [],
            "words": ["Replay", "Backfill", "Lambda and Kappa"],
            "steps": bug_steps(),
        },
        {
            "id": "live",
            "tone": "fix",
            "scene": "m7",
            "mode": "run",
            **lunch,
            "kicker": "So: run it live",
            "title": "Served, watched, loaded, and repaired",
            "text": f"The same lunchtime, live: the totals written to ClickHouse too, a monitor writing the pipeline's health, and the spend alert. Watch {ALERT['at'][11:19]}: {ALERT['wallet_id']} passes {money(SPEND_LIMIT_CENTS)} in {SAY[SPEND_WINDOW_MINUTES]} minutes."
            if ALERT
            else "The same lunchtime, live.",
            "points": [
                "Every total goes to Postgres and to ClickHouse, the serving store.",
                f"A monitor samples lag, how far behind and how fresh, every {EVERY_SECONDS:g} seconds; Grafana alerts past {BEHIND_ALERT_SECONDS} seconds behind, or {FRESH_PROMISE_SECONDS} seconds stale.",
                f"The wallet's state keeps its last {SPEND_WINDOW_MINUTES} minutes of payments: the spend alert.",
                "A nightly batch total adds the day up again from the log.",
            ],
            "words": [],
        },
        {
            "id": "proof",
            "tone": "fix",
            "scene": "m7",
            "mode": "closeup",
            "kicker": "The proof",
            "title": "The four problems, on the live system",
            "text": "Each one, played on the cluster, and measured.",
            "points": [],
            "words": [],
            "steps": proof_steps(),
        },
        {
            "id": "price",
            "tone": "fault",
            "scene": "m7",
            "mode": "closeup",
            "kicker": "The price",
            "title": "What running it live costs",
            "text": "A store, two boards, an alert and a batch: more to run and to watch.",
            "issue": f"{SAY[measured(7, 'containers')['value'] - measured(6, 'containers')['value']].capitalize()} more container; two writes for every payment; more for the person on call.",
            "fix": "Not fixed: it is the price of a pipeline people can rely on.",
            "points": [],
            "words": [],
            "steps": price_steps(),
        },
    ]


def _verdict(before, after) -> dict:
    if after == before:
        return {"word": "the same", "tone": "same"}
    return (
        {"word": "better", "tone": "good"}
        if after < before
        else {"word": "worse: the price", "tone": "bad"}
    )


def changed() -> list[dict]:
    one, two = (lambda n: measured(6, n)), (lambda n: measured(7, n))
    raw, added = two("serve_raw"), two("serve_added")
    return [
        {
            "ask": "On a quiet day, lost and counted twice",
            "before": f"lost {one('lost')['value']}, twice {one('doubled')['value']}",
            "after": f"lost {two('lost')['value']}, twice {two('doubled')['value']}",
            "verdict": _verdict(one("lost")["value"], two("lost")["value"]),
            "problem": "Correct on one store.",
            "fix": "Correct on Postgres and on ClickHouse."
            if both_equal()
            else "Postgres and ClickHouse differ: see the scorecard.",
        },
        {
            "ask": "Spend alerts against the answer key",
            "before": "not built",
            "after": "equal" if two("spend_alerts")["equal"] else "differ",
            "verdict": {"word": "better", "tone": "good"}
            if two("spend_alerts")["equal"]
            else {"word": "worse", "tone": "bad"},
            "problem": "The risk team's output did not exist.",
            "fix": f"{', '.join(sorted({a['wallet_id'] for a in quiet().alerts}))} only, at the moment the key says."
            if two("spend_alerts")["equal"]
            else "Differs from the answer key: see the scorecard.",
        },
        {
            "ask": "A minute added up from the raw events",
            "before": f"{raw['value']} ms, Postgres",
            "after": f"{raw['clickhouse']} ms, ClickHouse",
            "verdict": _verdict(raw["value"], raw["clickhouse"]),
            "problem": f"{raw['raw_rows']:,} raw events, on the store the job writes to.",
            "fix": "A serving store built to scan many rows.",
        },
        {
            "ask": "The board's read: the pre-added table",
            "before": f"{added['value']} ms, Postgres",
            "after": f"{added['value']} ms, Postgres",
            "verdict": _verdict(added["value"], added["value"]),
            "problem": f"{added['added_rows']} rows: small.",
            "fix": f"Postgres stays the board's store: ClickHouse takes {added['clickhouse']} ms for so few rows.",
        },
        {
            "ask": "Who is told when it falls behind?",
            "before": "nobody",
            "after": "the health board and its alert",
            "verdict": {"word": "better", "tone": "good"},
            "problem": "No board of the pipeline itself.",
            "fix": f"Lag, how far behind and how fresh, every {EVERY_SECONDS:g} seconds; an alert past {BEHIND_ALERT_SECONDS} seconds behind or {FRESH_PROMISE_SECONDS} seconds stale.",
        },
        {
            "ask": "How old is the number?",
            "before": f"half within {one('middle')['value']} s",
            "after": f"half within {two('middle')['value']} s",
            "verdict": _verdict(one("middle")["value"], two("middle")["value"]),
            "problem": "One store written per payment.",
            "fix": "Two stores written per payment.",
        },
        {
            "ask": "A backlog: how fast is it counted?",
            "before": f"{one('backlog')['value']:,} a second",
            "after": f"{two('backlog')['value']:,} a second",
            "verdict": {"word": "better", "tone": "good"}
            if two("backlog")["value"] > one("backlog")["value"]
            else {"word": "worse: the price", "tone": "bad"},
            "problem": "One store.",
            "fix": "Two stores.",
        },
        {
            "ask": "What does it run?",
            "before": f"{one('containers')['value']} containers, {one('memory')['value']:,} MB",
            "after": f"{two('containers')['value']} containers, {two('memory')['value']:,} MB",
            "verdict": _verdict(one("containers")["value"], two("containers")["value"]),
            "problem": "The cluster, the stores, the board.",
            "fix": "And ClickHouse.",
        },
        {
            "ask": "What must the person on call check?",
            "before": f"{one('on_call')['value']} things",
            "after": f"{two('on_call')['value']} things",
            "verdict": _verdict(one("on_call")["value"], two("on_call")["value"]),
            "problem": "The job, its checkpoints, its watermarks.",
            "fix": "Also the serving store, the health board, and the nightly batch.",
        },
        {
            "ask": "How much code of our own?",
            "before": f"{one('lines')['value']} lines",
            "after": f"{two('lines')['value']} lines",
            "verdict": _verdict(one("lines")["value"], two("lines")["value"]),
            "problem": "The job and its cluster.",
            "fix": "The serving store, the monitor, the alert check, the batch total.",
        },
    ]


STATUS = {"counted": 0, "set aside": 1, "late, kept": 4, "clock corrected": 5}


@lru_cache(maxsize=1)
def _built() -> str:
    run = quiet()
    late = {r["transaction_id"] for r in run.late}
    corrected = {r["transaction_id"] for r in run.corrected}
    alert = against_key(run.alerts)["made"]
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

    scene6 = {"kind": "kafka", "shared": False, "lanes": 3, "sender": "send, Avro v2", "transport": "Kafka + registry", "processor": "one Flink job", "store": "Postgres: totals",
              "reader_lines": ["1 decode, clock", "2 wallet: keyed", "3 minute: keyed"], "reader_tag": "SLOT", "reader_file": "task",
              "parts": ["registry", "dlq", "flink", "state", "checkpoint", "side"], "dlq": "0", "registry": [[1, "ok"], [2, "ok"]],
              "event_time": True, "keeps_late": True, "watermark_ms": WATERMARK_MINUTES * 60000, "twice": str(measured(6, "doubled")["value"]), "status": 8,
              "lateness_ms": ALLOWED_LATENESS_HOURS * 3600000, "lateness_words": f"{SAY[ALLOWED_LATENESS_HOURS]} hours", "checkpoint_s": CHECKPOINT_SECONDS,
              "checkpoint_words": f"{SAY[CHECKPOINT_SECONDS]} seconds", "slots": PARALLELISM}  # fmt: skip
    data = {
        "milestone": 7,
        "of": 7,
        "title": "Run it live",
        "lede": "Milestone 6 counts every transaction, late or not, one event at a time, on a laptop on a quiet day. This page asks what a live system must also do: serve new questions, be watched, take a sale day, and be repaired after our own bug. Then the live system, its proof, and the answer to the payments lead.",
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "day": f"{STREAM_START:%A} {STREAM_START.day} {STREAM_START:%B %Y}",
        "brokers": len(KAFKA.split(",")),
        "copies_words": SAY_TIMES[COPIES],
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "scenes": {
            "m6": scene6,
            "m7": {
                **scene6,
                "store": "Postgres + ClickHouse",
                "parts": [
                    "registry",
                    "dlq",
                    "flink",
                    "state",
                    "checkpoint",
                    "side",
                    "serving",
                    "health",
                    "batch",
                ],
                "twice": str(measured(7, "doubled")["value"]),
                "health_every": f"{EVERY_SECONDS:g}",
                "alert": {
                    "wallet": alert[0]["wallet_id"],
                    "words": f"over {money(SPEND_LIMIT_CENTS)} in {SAY[SPEND_WINDOW_MINUTES]} minutes",
                    "at_ms": ms(datetime.fromisoformat(alert[0]["at"])),
                }
                if alert
                else None,
            },
        },  # fmt: skip
        "categories": categories,
        "merchants": [""] + [MERCHANTS[m][0] for m in names],
        # id, kind, cents, category, merchant, sent, happened, partition, and what the live job did:
        # 0 counted, 1 set aside, 4 late but kept, 5 clock corrected.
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
                status(t),
            ]
            for t in messages()
        ],  # fmt: skip
        "chapters": chapters(),
        "words": [{"term": term, "meaning": meaning} for term, meaning in WORDS.items()],
        "changed": changed(),
        "answer": answer(),
        "still_wrong": STILL_WRONG,
        "next": NEXT,
    }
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
    if not found or re.search(
        r"\d+ errors?\b", listed
    ):  # a file that does not load hides its tests
        raise RuntimeError("The tests could not all be collected:\n" + listed[-2000:])
    return int(found.group(1))


def build_recap(tests: int | None = None) -> dict:
    m7 = lambda n: measured(7, n)  # noqa: E731
    rows = json.loads(SCORECARD.read_text())["rows"]
    notebooks = len(list((MILESTONE_DIR / "notebooks").glob("0*.ipynb")))
    raw, added = m7("serve_raw"), m7("serve_added")
    recap = {
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "problems": [
            {
                "title": "A new question scans the raw events",
                "before": f"{raw['value']} ms on {raw['raw_rows']:,} raw events, Postgres",
                "need": "A serving store, built to scan",
                "word": "Serving store, pre-added table",
                "after": f"{raw['clickhouse']} ms, ClickHouse; the board's table: {added['value']} ms, Postgres",
            },
            {
                "title": "Nobody is told when it falls behind",
                "before": "no board, no alert",
                "need": "Watch, and alert with what to do",
                "word": "Lag, freshness promise, alert",
                "after": f"the alert {m7('falls_behind')['value']}",
            },
            {
                "title": "Sale day",
                "before": "never tried",
                "need": "Find the hot key; know what partitions do",
                "word": "Hot key, skew, capacity",
                "after": m7("sale_day")["value"],
            },
            {
                "title": "Our own bug doubles refunds",
                "before": f"{m7('refund_bug')['wrong_before']} wallets wrong",
                "need": "Repair with proof",
                "word": "Replay, Lambda and Kappa",
                "after": f"{m7('refund_bug')['wrong_after']} wrong after the replay, in {m7('refund_bug')['seconds']} s",
            },
        ],
        "headline": {
            "before": str(m7("refund_bug")["wrong_before"]),
            "after": str(m7("refund_bug")["wrong_after"]),
            "fresh": str(m7("middle")["value"]),
        },
        "answer": answer(),
        "runs": [
            {"what": r["label"], "value": r["value"], "unit": r["unit"]}
            for r in rows
            if r["milestone"] == 7 and r["factor"] in ("correct", "fast", "survives")
        ],
        "all_milestones": [
            {
                "milestone": r["milestone"],
                "label": r["label"],
                "value": r["value"],
                "unit": r["unit"],
                "estimate": r["kind"] == "estimate",
            }
            for r in rows
            if r["name"]
            in (
                "lost",
                "doubled",
                "wrong_minute",
                "middle",
                "containers",
                "memory",
                "cloud",
                "lines",
                "on_call",
            )
        ],
        "trigger": "",
        "flink": {
            "lateness_words": f"{SAY[ALLOWED_LATENESS_HOURS]} hours",
            "checkpoint_words": f"{SAY[CHECKPOINT_SECONDS]} seconds",
            "slots": PARALLELISM,
        },
        "scene_text": {
            "before": {
                "aria": "Milestone 6's pipeline: the Flink job, keyed state, a side output, checkpoints, the store",
                "note": "a watermark per partition",
                "bad": False,
                "sender": "send, Avro v2",
                "reader": ["1 decode, clock", "2 wallet: keyed", "3 minute: keyed"],
                "store": "Postgres: totals",
            },
            "after": {
                "aria": "The live pipeline: the Flink job with the spend alert, Postgres and ClickHouse, the health board and its alert, and the nightly batch total",
                "note": "served, watched, repaired",
                "bad": False,
                "sender": "send, Avro v2",
                "reader": ["1 decode, clock", "2 wallet: alert", "3 minute: keyed"],
                "store": "Postgres + ClickHouse",
            },
        },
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
            # the faults this milestone plays, each once: the distinct drill commands of its rows
            "drills": len(
                {
                    r["command"]
                    for r in rows
                    if r["milestone"] == 7
                    and ("--drill" in r["command"] or "drills.stop_" in r["command"])
                }
            ),
            "planted_cases_fixed": len(
                [c for c in json.loads(PLANTED.read_text())["cases"] if c["fixed_in"] == 7]
            ),
            "words": len(WORDS),
        },
    }
    recap["headings"] = {
        "eyebrow": "Milestone 7 of 7",
        "problems": f"{SAY[len(recap['problems'])].capitalize()} problems, played on the live job",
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
