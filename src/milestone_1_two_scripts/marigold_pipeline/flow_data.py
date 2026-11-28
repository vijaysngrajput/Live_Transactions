"""Build the numbers shown on milestone_1_flow.html and milestone_1_recap.html.

The pages must never show a number typed by hand. This script plays the fixed stream through
this milestone's real code, with each drill, in a temporary folder. It writes down what
happened at each step, and puts that into the pages.

    uv run python -m marigold_pipeline.flow_data          write the pages' data
    uv run python -m marigold_pipeline.flow_data --check  fail if a page is out of date

It never touches data/m1, your own run.
"""

import json
import re
import subprocess
import sys
import tempfile
from functools import lru_cache
from pathlib import Path

from compare import tables
from compare.compare import load_key
from drills import plan
from generator import cases as planted_cases
from generator import planted
from generator.catalog import MERCHANTS, minute_text, money
from generator.generate import Transaction, messages, transactions
from marigold_pipeline import log_file
from marigold_pipeline.config import MILESTONE_DIR, PROJECT_DIR, Paths
from marigold_pipeline.pipeline import play

PAGE = MILESTONE_DIR / "milestone_1_flow.html"
RECAP_PAGE = MILESTONE_DIR / "milestone_1_recap.html"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)

QUESTION = "How much money moved in the last minute, how old is that number, and can I trust it?"
STILL_WRONG = (
    "One file on one disk, one reader. A second team cannot read it. "
    "It cannot be made faster. If the disk dies, the events die."
)
NEXT = (
    "milestone 2, Kafka: one log, many readers. The file becomes a log that is copied, "
    "shared and split, so that three readers can work on it."
)

# The words this milestone teaches. The meanings are the same as in GLOSSARY.md.
WORDS = {
    "Event": "A record of one thing that happened, at one moment. It is never changed afterwards.",
    "Stream": "Events that keep arriving, one after another, with no last one.",
    "Batch and streaming": "Batch waits until the data is complete, then processes all of it. "
    "Streaming processes each event as it arrives.",
    "Producer": "A program that sends events. Here it is the sender, which plays the phones.",
    "Consumer": "A program that reads events and does something with them. Here it is the reader.",
    "Long-running process": "A program with no last line. It runs until somebody stops it, "
    "or until it crashes.",
    "Buffer": "A place where events wait between two programs, so that one can stop "
    "and the other loses nothing.",
    "Log": "A file that is only added to at the end. Reading takes nothing away, "
    "so it can be read again from any place.",
    "Offset": "A reader's place in a log: how far it has read.",
    "At-least-once": "No event is lost, and an event can be counted twice. "
    "The reader counts first, then saves its place.",
    "At-most-once": "No event is counted twice, and an event can be lost. "
    "The reader saves its place first, then counts.",
}

BOXES = [
    {"id": "phones", "name": "Phones", "role": "send"},
    {"id": "transport", "name": "Transport", "role": "carries"},
    {"id": "processor", "name": "Processor", "role": "adds up"},
    {"id": "store", "name": "Store", "role": "serves"},
    {"id": "dashboard", "name": "Dashboard", "role": "shows"},
]
STRIPS = ["Dead-letter queue", "Schema registry", "State and checkpoints", "Monitoring"]

# What is inside each box, at the start of this milestone and at its end.
BEFORE = {
    "phones": "sender",
    "transport": "nothing",
    "processor": "reader",
    "store": "SQLite",
    "dashboard": "a printed table",
}
AFTER = {**BEFORE, "transport": "a file: events.log", "processor": "reader, with a saved place"}

LEARNED = [
    ["A message needs a place to wait.", "With nothing between two programs, the second must never stop. It will stop."],
    ["A log is only added to, and never eaten.", "Reading takes nothing away. So a reader can come back, and a second reader can start from the top."],
    ["A reader must remember its place.", "The place is called an offset. Without it, a restart counts everything again."],
    ["Two writes to two places cannot be made safe by their order.", "Count first, and a crash counts twice. Save the place first, and a crash loses. There is no third order."],
    ["Hold every run against an answer key.", "No error was raised in any of these runs. Only the comparison showed the wrong numbers."],
]

QUIZ = [
    {
        "question": "The reader was down for ten seconds at lunchtime. Your manager asks: did we lose any transactions? What decides the answer?",
        "answer": "Where the messages waited. With nothing between the sender and the reader, the 4 messages of those ten seconds had no place to wait, and they are gone. With a file between them, the sender kept writing, the reader read the 4 lines when it came back, and nothing was lost.",
    },
    {
        "question": "After a crash the reader counts a transaction twice. A teammate says: easy, save the place before you count. What do you say?",
        "answer": "Then a crash loses the transaction. In the drill with three crashes, the first order counts 3 twice and the second order loses 3. The count and the place are two writes to two files, and a crash can always fall between them. The order only chooses the fault.",
    },
    {
        "question": "After a restart the dashboard has counted 2,312 transactions. The phones sent 1,561. No program printed an error. What happened?",
        "answer": "The reader started with no saved place. So it read the file from the top, and counted 751 transactions a second time. The file is not at fault: it kept everything, as a log must. The reader has to remember its offset.",
    },
]


def clock(moment) -> str:
    return moment.strftime("%H:%M:%S")


def label(t: Transaction) -> str:
    kind = {"top_up": "Top-up", "payment": "Payment", "refund": "Refund"}[t.kind]
    return f"{kind}, {MERCHANTS[t.merchant_id][0]}" if t.merchant_id else kind


def card(t: Transaction, sub: str, tone: str = "") -> dict:
    return {"id": t.transaction_id, "amount": money(t.amount_cents), "sub": sub, "tone": tone}


def by_id(transaction_id: str) -> Transaction:
    return next(t for t in messages() if t.transaction_id == transaction_id)


def watched(pipeline: str, save_place: str, drill, focus: set[str]) -> dict:
    """Play the stream once. Keep what the store held right after each thing that happened to `focus`."""
    seen: list[dict] = []
    with tempfile.TemporaryDirectory() as folder:
        where = Paths(Path(folder))

        def watch(what: str, **details) -> None:
            if "event" in details:
                transaction_id = details["event"]["transaction_id"]
            elif "message" in details:
                transaction_id = details["message"].transaction_id
            else:
                transaction_id = details.get("transaction_id")
            entry = {"what": what, "id": transaction_id, "place": details.get("place")}
            near = transaction_id in focus or (seen and seen[-1]["id"] in focus and transaction_id is None)
            if near and what != "sent":
                entry["tables"] = tables.read_sqlite(where.database)
                entry["saved_place"] = log_file.read_place(where.place_file)
            seen.append(entry)

        run = play(pipeline, save_place, drill, where, watch=watch)
        final = tables.read_sqlite(where.database)
        lines = log_file.lines_waiting(where.events_file, 0)
    return {"run": run, "seen": seen, "final": final, "lines": lines}


def _cell(made: dict, minute: str, category: str) -> dict:
    return made["money_per_minute"].get((minute, category), {"payments": 0, "amount_cents": 0})


def cell_text(made: dict, minute: str, category: str) -> str:
    row = _cell(made, minute, category)
    return f"{row['payments']} payment{'' if row['payments'] == 1 else 's'}, {money(row['amount_cents'])}"


def wallet_text(made: dict, wallet: str) -> str:
    row = made["wallet_balance"].get(wallet, {"balance_cents": 0})
    return money(row["balance_cents"])


def counts(result: dict) -> dict:
    return {"lost": result["lost"], "doubled": result["doubled"], "wrong_minute": result["wrong_minute"]}


def step(step_id, phase, active, title, text, word, when, boxes, **more) -> dict:
    return {
        "id": step_id,
        "phase": phase,
        "active": active,
        "title": title,
        "text": text,
        "word": {"term": word, "meaning": WORDS[word]},
        "clock": when,
        "boxes": boxes,
        "problem": False,
        "plant": False,
        "moves": [],
        **more,
    }


def box(count: str = "", cards: list | None = None) -> dict:
    return {"count": count, "cards": cards or []}


# ---- Case 1: the reader is stopped for ten seconds ---------------------------------------


def case_stop() -> dict:
    down = planted_cases.sent_while_the_reader_is_down()
    first = down[0]
    ids = {t.transaction_id for t in down}
    key = load_key()
    stream = list(messages())
    before_stop = stream[stream.index(down[0]) - 1]
    after_stop = stream[stream.index(down[-1]) + 1]
    quiet = play("direct", folder=tempfile.mkdtemp()).result
    lost = watched("direct", "after", plan.stop_the_reader(), ids | {before_stop.transaction_id})
    kept = watched("file", "after", plan.stop_the_reader(), ids)
    minute, wallet = minute_text(first.happened_at), "W037"
    place_before = next(e["place"] for e in kept["seen"] if e["what"] == "started" and e["place"])
    top_up = next(t for t in down if t.kind == "top_up")

    cards_down = [card(t, f"{label(t)} · sent {clock(t.sent_time)}") for t in down]
    lost_cards = [{**c, "tone": "bad", "sub": c["sub"] + " · lost"} for c in cards_down]
    wait_cards = [{**c, "tone": "changed", "sub": "a line in the file, waiting"} for c in cards_down]
    good_cards = [{**c, "tone": "good", "sub": "counted once"} for c in cards_down]
    paid = sum(t.amount_cents for t in down if t.kind == "payment")
    key_cell = cell_text(key, minute, "cafe")

    steps = [
        step(
            "happened", "before", "phones",
            "A customer adds money to their wallet",
            f"It is {clock(before_stop.happened_at)}. Wallet {before_stop.wallet_id} adds {money(before_stop.amount_cents)}. "
            f"The phone makes one message for it, with the id {before_stop.transaction_id}. "
            "That message is an event: a record of one thing that happened.",
            "Event", clock(before_stop.happened_at),
            {"phones": box("1 event", [card(before_stop, label(before_stop))])},
        ),
        step(
            "stream", "before", "phones",
            "It is one of 1,561",
            f"The phones send {len(stream):,} events between 11:30 and 13:00, one after another. "
            "Nobody knows which one is the last. Events that keep arriving like this are a stream.",
            "Stream", clock(before_stop.sent_time),
            {"phones": box(f"{len(stream):,} events in 90 minutes", [card(before_stop, label(before_stop))])},
        ),
        step(
            "two_scripts", "before", "processor",
            "Two scripts: the sender hands each event to the reader",
            f"The sender hands {before_stop.transaction_id} straight to the reader. The reader adds it to the store, "
            "and waits for the next one. The sender is a producer. The reader is a consumer. There is nothing between them.",
            "Producer", clock(before_stop.sent_time),
            {
                "phones": box("the sender", [card(before_stop, "handed over")]),
                "transport": box("nothing here"),
                "processor": box("the reader is running", [card(before_stop, "counted", "good")]),
                "store": box(f"wallet {before_stop.wallet_id}: {wallet_text(next(e['tables'] for e in lost['seen'] if e['what'] == 'counted' and e['id'] == before_stop.transaction_id), before_stop.wallet_id)}"),
            },
            moves=[{"from": "phones", "to": "processor"}],
        ),
        step(
            "stopped", "before", "processor",
            "The reader is stopped for ten seconds",
            "At 12:20:00 the reader stops. Maybe its computer restarts. Maybe somebody ships a new version. "
            "A reader is a program with no last line, so one day it will stop when it should not.",
            "Long-running process", "12:20:00",
            {"phones": box("the sender keeps sending"), "transport": box("nothing here"), "processor": box("the reader is stopped")},
            problem=True, plant=True,
        ),
        step(
            "lost", "before", "transport",
            "Four events have nowhere to wait",
            f"In those ten seconds the phones send {len(down)} events. The sender tries to hand each one over. "
            "Nobody is listening. The sender keeps nothing, so all four are gone. "
            "What is missing here is a buffer: a place where events can wait.",
            "Buffer", clock(down[-1].sent_time),
            {
                "phones": box(f"{len(down)} events sent", cards_down),
                "transport": box("nothing here: 4 events lost", lost_cards),
                "processor": box("the reader is stopped"),
            },
            problem=True, moves=[{"from": "phones", "to": "transport"}],
        ),
        step(
            "back", "before", "processor",
            "The reader comes back, and nobody knows",
            f"At 12:20:10 the reader starts again. The next event, {after_stop.transaction_id}, is counted as usual. "
            "No program printed an error. The reader is a consumer: it can only count what reaches it.",
            "Consumer", clock(after_stop.sent_time),
            {
                "phones": box("the sender", [card(after_stop, "handed over")]),
                "transport": box("nothing here"),
                "processor": box("the reader is running", [card(after_stop, "counted", "good")]),
            },
            moves=[{"from": "phones", "to": "processor"}],
        ),
        step(
            "wrong_number", "before", "dashboard",
            "The dashboard is wrong, and looks fine",
            f"Minute 12:20, cafe: the dashboard has {cell_text(lost['final'], minute, 'cafe')}. The answer key has {key_cell}. "
            f"A customer added {money(top_up.amount_cents)} to wallet {wallet}, and the dashboard shows {wallet_text(lost['final'], wallet)}. "
            "The answer key was made the batch way: all the events of the day, added up at the end. It is right, and it is 90 minutes late.",
            "Batch and streaming", "13:00:00",
            {
                "store": box(f"12:20 cafe: {cell_text(lost['final'], minute, 'cafe')}"),
                "dashboard": box(
                    f"lost {lost['run'].result['lost']}",
                    [
                        {"id": "12:20 cafe", "amount": cell_text(lost["final"], minute, "cafe"), "sub": f"answer key: {key_cell}", "tone": "bad"},
                        {"id": f"wallet {wallet}", "amount": wallet_text(lost["final"], wallet), "sub": f"answer key: {wallet_text(key, wallet)}", "tone": "bad"},
                    ],
                ),
            },
            problem=True, counts=counts(lost["run"].result),
        ),
        step(
            "file", "after", "transport",
            "The fix: write every event to a file first",
            "Play the same ten seconds again, with one change. The sender does not hand events to the reader. "
            "It adds each one at the end of a file. A line is never changed, and never removed. A file used this way is a log.",
            "Log", clock(before_stop.sent_time),
            {
                "phones": box("the sender", [card(before_stop, "added to the file")]),
                "transport": box(f"events.log: {stream.index(before_stop) + 1} lines", [card(before_stop, "the newest line", "changed")]),
                "processor": box("the reader follows the file"),
            },
            moves=[{"from": "phones", "to": "transport"}],
        ),
        step(
            "waiting", "after", "transport",
            "The reader stops again. The four events wait",
            f"From 12:20:00 to 12:20:10 the reader is down, as before. The sender does not notice: it only writes to the file. "
            f"The {len(down)} events are four lines in the file. The file is now a buffer between the two programs.",
            "Buffer", clock(down[-1].sent_time),
            {
                "phones": box(f"{len(down)} events sent", cards_down),
                "transport": box(f"events.log: {len(down)} lines not read yet", wait_cards),
                "processor": box("the reader is stopped"),
            },
            plant=True, moves=[{"from": "phones", "to": "transport"}],
        ),
        step(
            "place", "after", "processor",
            "The reader comes back, and knows where it was",
            f"The reader saved its place after every event. The place is one number: byte {place_before:,} of the file. "
            "That number is its offset. It starts reading there, and finds the four lines it missed.",
            "Offset", "12:20:10",
            {
                "transport": box(f"events.log: read again from byte {place_before:,}", wait_cards),
                "processor": box(f"reader.place: {place_before:,}", good_cards),
                "store": box(f"12:20 cafe: {key_cell}"),
            },
            moves=[{"from": "transport", "to": "processor"}, {"from": "processor", "to": "store"}],
        ),
        step(
            "right_number", "after", "dashboard",
            "Nothing is lost",
            f"Minute 12:20, cafe: {cell_text(kept['final'], minute, 'cafe')}, the same as the answer key. Wallet {wallet}: {wallet_text(kept['final'], wallet)}. "
            f"The {money(paid)} of payments and the {money(top_up.amount_cents)} top-up are all there. "
            "The reader counted each event, then saved its place. That order never loses an event. It is called at-least-once.",
            "At-least-once", "13:00:00",
            {
                "store": box(f"12:20 cafe: {cell_text(kept['final'], minute, 'cafe')}"),
                "dashboard": box(
                    "lost 0",
                    [
                        {"id": "12:20 cafe", "amount": cell_text(kept["final"], minute, "cafe"), "sub": "equal to the answer key", "tone": "good"},
                        {"id": f"wallet {wallet}", "amount": wallet_text(kept["final"], wallet), "sub": "equal to the answer key", "tone": "good"},
                    ],
                ),
            },
            counts=counts(kept["run"].result),
        ),
        step(
            "still_wrong", "after", "processor",
            "But the reader now does two things, and a crash can fall between them",
            "For every event the reader counts it, and saves its place. Those are two writes to two files. "
            "Stop the reader between them, and the event is counted twice. Put the place first, and the event is lost: that order is called at-most-once. "
            "Pick the next fault above to watch it happen.",
            "At-most-once", "13:00:00",
            {"processor": box("1. count   2. save the place"), "dashboard": box(f"wrong minute {quiet['wrong_minute']}: two phones were offline")},
            problem=True, counts=counts(kept["run"].result),
        ),
    ]
    return {
        "id": "stop",
        "label": "Case 1",
        "hint": "The reader is stopped for ten seconds",
        "name": "The reader is stopped for ten seconds",
        "where": "12:20:00 to 12:20:10 · four events are sent",
        "says_label": "Minute 12:20, cafe, with nothing between the two scripts",
        "dashboard_says": cell_text(lost["final"], minute, "cafe"),
        "answer_key_says": key_cell,
        "fixed": "Fixed in this milestone: a file between the two scripts.",
        "steps": steps,
    }


# ---- Case 2: the reader crashes between its two lines -------------------------------------


def case_crash(save_place: str) -> dict:
    victim = by_id("W106-0007")
    key = load_key()
    minute, wallet = minute_text(victim.happened_at), victim.wallet_id
    seen = watched("file", save_place, plan.crash_the_reader(), {victim.transaction_id})
    events = [e for e in seen["seen"] if e["id"] == victim.transaction_id or "tables" in e]
    counted = [e for e in events if e["what"] == "counted"]
    crashed = next(e for e in events if e["what"] == "crashed")
    line_number = list(messages()).index(victim) + 1
    # Where the line starts and ends in the file: the bytes of every line before it.
    old_place = sum(len(t.line().encode()) + 1 for t in list(messages())[: line_number - 1])
    new_place = old_place + len(victim.line().encode()) + 1
    final, result = seen["final"], seen["run"].result
    pay = card(victim, label(victim))
    key_wallet, key_cell = wallet_text(key, wallet), cell_text(key, minute, "pharmacy")
    crash_ids = ", ".join(t.transaction_id for t in planted_cases.crash_transactions())

    opening = [
        step(
            "happened", "after", "phones",
            "A customer pays at a pharmacy",
            f"It is {clock(victim.happened_at)}. Wallet {wallet} pays {money(victim.amount_cents)} at {MERCHANTS[victim.merchant_id][0]}. "
            f"The phone sends one event: {victim.transaction_id}.",
            "Event", clock(victim.happened_at),
            {"phones": box("1 event", [pay])},
        ),
        step(
            "appended", "after", "transport",
            "The sender adds it to the file",
            f"It becomes line {line_number:,} of events.log. The line starts at byte {old_place:,} and ends at byte {new_place:,}. "
            f"The reader's saved place is {old_place:,}: it has read everything before this line.",
            "Log", clock(victim.sent_time),
            {
                "phones": box("the sender", [card(victim, "added to the file")]),
                "transport": box(f"events.log: line {line_number:,}", [card(victim, f"bytes {old_place:,} to {new_place:,}", "changed")]),
                "processor": box(f"reader.place: {old_place:,}"),
            },
            moves=[{"from": "phones", "to": "transport"}],
        ),
    ]

    if save_place == "after":
        once, twice = counted[0]["tables"], counted[1]["tables"]
        middle = [
            step(
                "counted", "after", "store",
                "Line 1 of the reader: count it",
                f"The reader adds the payment to the store. Wallet {wallet} goes to {wallet_text(once, wallet)}. "
                f"Minute 12:20, pharmacy, is now {cell_text(once, minute, 'pharmacy')}. The place is not saved yet.",
                "Consumer", clock(victim.sent_time),
                {
                    "transport": box(f"events.log: line {line_number:,}", [card(victim, "being read", "changed")]),
                    "processor": box(f"reader.place: still {old_place:,}", [card(victim, "1. counted", "good")]),
                    "store": box(f"wallet {wallet}: {wallet_text(once, wallet)}", [{"id": "12:20 pharmacy", "amount": cell_text(once, minute, "pharmacy"), "sub": "the payment is in", "tone": "good"}]),
                },
                code="self._count(event)            # 1. count\nself.between(event)           #    a crash here counts the transaction twice\nself._save(next_place)        # 2. save the place",
                moves=[{"from": "transport", "to": "processor"}, {"from": "processor", "to": "store"}],
            ),
            step(
                "crash", "after", "processor",
                "The reader crashes before line 2",
                f"The reader stops right here, between its two lines. The store has the payment. "
                f"The place file still says {crashed['saved_place']:,}, the start of this line. Nothing saw the crash but the reader.",
                "Long-running process", clock(victim.sent_time),
                {
                    "processor": box("crashed between line 1 and line 2", [card(victim, "counted. Place not saved", "bad")]),
                    "store": box(f"wallet {wallet}: {wallet_text(once, wallet)}"),
                },
                problem=True, plant=True,
            ),
            step(
                "again", "after", "processor",
                "It starts again, and reads the same line",
                f"A reader that starts reads its saved place: {old_place:,}. For the reader, this line was never read. "
                "So it reads the line again, and counts the payment a second time. Then it saves the place. Nothing was lost. That is the promise of at-least-once.",
                "At-least-once", clock(victim.sent_time),
                {
                    "transport": box(f"events.log: read again from byte {old_place:,}", [card(victim, "read a second time", "bad")]),
                    "processor": box(f"reader.place: {new_place:,}", [card(victim, "counted again", "bad")]),
                    "store": box(f"wallet {wallet}: {wallet_text(twice, wallet)}", [{"id": "12:20 pharmacy", "amount": cell_text(twice, minute, "pharmacy"), "sub": "the payment is in twice", "tone": "bad"}]),
                },
                problem=True,
                moves=[{"from": "transport", "to": "processor"}, {"from": "processor", "to": "store"}],
            ),
        ]
        ending = (
            f"The customer paid {money(victim.amount_cents)} once. The dashboard took it twice. Their balance shows {wallet_text(final, wallet)}, and the answer key says {key_wallet}. "
            f"The drill crashes the reader three times ({crash_ids}), so three transactions are counted twice. "
            "Now pick the next fault: the same crash, with the two lines the other way round."
        )
        name, hint = "A crash, when the reader counts first", "Count, then save the place: counted twice"
    else:
        after_crash = crashed["tables"]
        middle = [
            step(
                "saved", "after", "processor",
                "Line 1 of the reader: save the place",
                f"This reader has its two lines the other way round. First it writes {new_place:,} to the place file: "
                "'I have read this line.' It has not counted the payment yet.",
                "Offset", clock(victim.sent_time),
                {
                    "transport": box(f"events.log: line {line_number:,}", [card(victim, "being read", "changed")]),
                    "processor": box(f"reader.place: {new_place:,}", [card(victim, "1. place saved", "changed")]),
                    "store": box(f"wallet {wallet}: {wallet_text(after_crash, wallet)}"),
                },
                code="self._save(next_place)        # 1. save the place\nself.between(event)           #    a crash here loses the transaction\nself._count(event)            # 2. count",
                moves=[{"from": "transport", "to": "processor"}],
            ),
            step(
                "crash", "after", "processor",
                "The reader crashes before line 2",
                f"The reader stops between its two lines. The place file says {crashed['saved_place']:,}: the line is behind it. "
                f"The store never got the payment. Wallet {wallet} still shows {wallet_text(after_crash, wallet)}.",
                "Long-running process", clock(victim.sent_time),
                {
                    "processor": box("crashed between line 1 and line 2", [card(victim, "place saved. Not counted", "bad")]),
                    "store": box(f"wallet {wallet}: {wallet_text(after_crash, wallet)}"),
                },
                problem=True, plant=True,
            ),
            step(
                "again", "after", "processor",
                "It starts again, after the line",
                f"A reader that starts reads its saved place: {new_place:,}. For the reader, this line is done. "
                "It carries on with the next line, and never reads this one again. Nothing is counted twice. That is the promise of at-most-once.",
                "At-most-once", clock(victim.sent_time),
                {
                    "transport": box(f"events.log: read from byte {new_place:,}", [card(victim, "never read again", "bad")]),
                    "processor": box(f"reader.place: {new_place:,}"),
                    "store": box(f"wallet {wallet}: {wallet_text(after_crash, wallet)}", [{"id": "12:20 pharmacy", "amount": cell_text(after_crash, minute, "pharmacy"), "sub": "the payment is missing", "tone": "bad"}]),
                },
                problem=True,
            ),
        ]
        ending = (
            f"The customer paid {money(victim.amount_cents)}. The dashboard never took it. Their balance shows {wallet_text(final, wallet)}, and the answer key says {key_wallet}. "
            f"With three crashes ({crash_ids}), three transactions are lost. "
            "Two lines have two orders, and both are wrong. Milestone 3 fixes it another way."
        )
        name, hint = "The same crash, when the reader saves its place first", "Save the place, then count: lost"

    closing = [
        step(
            "wrong_number", "after", "dashboard",
            "The dashboard is wrong, and nothing failed",
            ending,
            "Batch and streaming", "13:00:00",
            {
                "store": box(f"12:20 pharmacy: {cell_text(final, minute, 'pharmacy')}"),
                "dashboard": box(
                    f"lost {result['lost']} · counted twice {result['doubled']}",
                    [
                        {"id": f"wallet {wallet}", "amount": wallet_text(final, wallet), "sub": f"answer key: {key_wallet}", "tone": "bad"},
                        {"id": "12:20 pharmacy", "amount": cell_text(final, minute, "pharmacy"), "sub": f"answer key: {key_cell}", "tone": "bad"},
                    ],
                ),
            },
            problem=True, counts=counts(result),
        ),
    ]
    return {
        "id": "crash_" + save_place,
        "label": "Case 2" + ("a" if save_place == "after" else "b"),
        "hint": hint,
        "name": name,
        "where": f"{clock(victim.sent_time)} · {victim.transaction_id}, a payment of {money(victim.amount_cents)}",
        "says_label": f"Wallet {wallet} at the end of the stream",
        "dashboard_says": wallet_text(final, wallet),
        "answer_key_says": key_wallet,
        "fixed": "Not fixed in this milestone. Milestone 3: every transaction counted once.",
        "steps": opening + middle + closing,
    }


# ---- Cases 10 and 11: seen in the numbers, explained in milestone 5 ------------------------


def case_offline() -> dict:
    late = [t for t in planted_cases.late_payments() if t.wallet_id == planted.OFFLINE_4]
    first = late[0]
    key = load_key()
    seen = watched("file", "after", plan.NO_DRILL, {first.transaction_id})
    final, result = seen["final"], seen["run"].result
    own, arrived = minute_text(first.happened_at), minute_text(first.sent_time)
    cards = [card(t, f"{label(t)} · paid {clock(t.happened_at)}") for t in late]
    steps = [
        step(
            "happened", "after", "phones",
            "A phone with no signal pays three times",
            f"Wallet {first.wallet_id} has no signal from 12:14:10 to 12:18:21. A tap still works: the phone keeps each payment and sends it later. "
            f"It pays at {', '.join(clock(t.happened_at) for t in late)}. Each event has its own event_time.",
            "Event", clock(late[-1].happened_at),
            {"phones": box("3 events, kept on the phone", cards)},
        ),
        step(
            "sent", "after", "transport",
            "The signal is back, and all three are sent",
            f"At {clock(first.sent_time)} the phone sends the three events, one after another. They are added to the file like any other line. "
            "Nothing is lost, and nothing is doubled.",
            "Log", clock(first.sent_time),
            {
                "phones": box("3 events sent", cards),
                "transport": box("events.log: 3 new lines", [{**c, "tone": "changed", "sub": f"sent {clock(first.sent_time)}"} for c in cards]),
            },
            plant=True, moves=[{"from": "phones", "to": "transport"}],
        ),
        step(
            "counted", "after", "processor",
            "The reader files them under the minute they reached us",
            f"The reader takes the minute from sent_time. It does not look at event_time. So the coffee of {clock(first.happened_at)} goes into minute {arrived[-5:]}. "
            "The reader is a consumer that does the simplest thing, and the simplest thing is wrong here.",
            "Consumer", clock(first.sent_time),
            {
                "transport": box("events.log", [{**cards[0], "tone": "changed"}]),
                "processor": box("minute = sent_time", [{**c, "tone": "bad", "sub": f"filed under {arrived[-5:]}"} for c in cards]),
                "store": box(f"{arrived[-5:]} cafe: {cell_text(final, arrived, 'cafe')}"),
            },
            code='minute = event["sent_time"][:16]   # the minute the message reached us',
            problem=True,
            moves=[{"from": "transport", "to": "processor"}, {"from": "processor", "to": "store"}],
        ),
        step(
            "wrong_number", "after", "dashboard",
            "Three minutes are too low, and one is too high",
            f"Minute {own[-5:]}, cafe: the dashboard has {cell_text(final, own, 'cafe')}, and the answer key has {cell_text(key, own, 'cafe')}. "
            f"Minute {arrived[-5:]}, cafe: {cell_text(final, arrived, 'cafe')} against {cell_text(key, arrived, 'cafe')}. "
            f"With a second phone that was offline for forty minutes, {result['wrong_minute']} payments are in the wrong minute. "
            "Every run of this milestone has them. Milestone 5 is about time, and fixes this.",
            "Batch and streaming", "13:00:00",
            {
                "store": box(f"{own[-5:]} cafe: {cell_text(final, own, 'cafe')}"),
                "dashboard": box(
                    f"wrong minute {result['wrong_minute']}",
                    [
                        {"id": f"{own[-5:]} cafe", "amount": cell_text(final, own, "cafe"), "sub": f"answer key: {cell_text(key, own, 'cafe')}", "tone": "bad"},
                        {"id": f"{arrived[-5:]} cafe", "amount": cell_text(final, arrived, "cafe"), "sub": f"answer key: {cell_text(key, arrived, 'cafe')}", "tone": "bad"},
                    ],
                ),
            },
            problem=True, counts=counts(result),
        ),
    ]
    return {
        "id": "offline",
        "label": "Case 10",
        "hint": "A phone was offline for four minutes",
        "name": "A phone was offline for four minutes",
        "where": "No signal from 12:14:10 to 12:18:21 · three payments",
        "says_label": f"Minute {own[-5:]}, cafe",
        "dashboard_says": cell_text(final, own, "cafe"),
        "answer_key_says": cell_text(key, own, "cafe"),
        "fixed": "Seen in the numbers from this milestone on. Explained and fixed in milestone 5.",
        "steps": steps,
    }


# ---- The pages -------------------------------------------------------------------------------


def scorecard_rows() -> list[dict]:
    """Milestone 1's rows of the scorecard, as measured. They are read, not measured again."""
    if not SCORECARD.exists():
        return []
    rows = json.loads(SCORECARD.read_text())["rows"]
    keep = ("factor", "name", "label", "value", "unit", "kind", "note", "command")
    return [{k: row.get(k) for k in keep} for row in rows if row["milestone"] == 1]


@lru_cache(maxsize=1)
def _built() -> str:
    cases = [case_stop(), case_crash("after"), case_crash("before"), case_offline()]
    data = {
        "milestone": 1,
        "of": 7,
        "title": "Two scripts, and what they lose",
        "lede": "Marigold Pay is a fictional wallet app. Every tap of a phone is one event. Two plain Python scripts take the events "
        "to a dashboard. Pick a fault, and watch real transactions of the fixed stream go through the five boxes: first wrong, then right.",
        "boxes": BOXES,
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "phases": {
            "before": "Before: two scripts, with nothing between them",
            "after": "After: a file between them, and a reader that remembers its place",
        },
        "cases": cases,
        "words": [{"term": term, "meaning": meaning} for term, meaning in WORDS.items()],
        "scorecard": scorecard_rows(),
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
        cwd=MILESTONE_DIR, capture_output=True, text=True,
    ).stdout  # fmt: skip
    found = re.search(r"(\d+) tests? collected", listed)
    return int(found.group(1)) if found else 0


def build_recap(tests: int | None = None) -> dict:
    flow = build()
    stop, after, before = flow["cases"][0], flow["cases"][1], flow["cases"][2]
    down = planted_cases.sent_while_the_reader_is_down()
    key = load_key()
    with tempfile.TemporaryDirectory() as folder:
        quiet = play("direct", folder=folder)
        direct = play("direct", drill=plan.stop_the_reader(), folder=folder)
        filed = play("file", "after", plan.stop_the_reader(), folder)
        never = play("file", "never", plan.stop_the_reader(), folder)
        crash_after = play("file", "after", plan.crash_the_reader(), folder)
        crash_before = play("file", "before", plan.crash_the_reader(), folder)
        after_tables = None
    del after_tables
    runs = [
        {"what": "Two scripts, a quiet day", "drill": "Nothing is stopped", **counts(quiet.result), "counted": quiet.counted},
        {"what": "Two scripts, nothing between them", "drill": "The reader is stopped for ten seconds", **counts(direct.result), "counted": direct.counted, "bad": True},
        {"what": "A file between them", "drill": "The reader is stopped for ten seconds", **counts(filed.result), "counted": filed.counted, "good": True},
        {"what": "A file, and no saved place", "drill": "The reader is stopped for ten seconds", **counts(never.result), "counted": never.counted, "bad": True},
        {"what": "Count, then save the place", "drill": "The reader crashes three times", **counts(crash_after.result), "counted": crash_after.counted, "bad": True},
        {"what": "Save the place, then count", "drill": "The reader crashes three times", **counts(crash_before.result), "counted": crash_before.counted, "bad": True},
    ]
    notebooks = len(list((MILESTONE_DIR / "notebooks").glob("0*.ipynb")))
    return {
        "question": QUESTION,
        "stream": {
            "transactions": f"{quiet.sent:,}",
            "payments": f"{sum(1 for t in transactions() if t.kind == 'payment'):,}",
            "paid": money(sum(t.amount_cents for t in transactions() if t.kind == "payment")),
            "wallets": len(key["wallet_balance"]),
        },
        "stop": {
            "lost": direct.result["lost"],
            "lost_with_file": filed.result["lost"],
            "events": [
                {"id": t.transaction_id, "what": label(t), "amount": money(t.amount_cents), "sent": clock(t.sent_time)}
                for t in down
            ],
            "cell": stop["says_label"],
            "dashboard": stop["dashboard_says"],
            "answer_key": stop["answer_key_says"],
        },
        "crash": {
            "wallet": "W106",
            "paid": money(by_id("W106-0007").amount_cents),
            "answer_key": after["answer_key_says"],
            "counted_twice": after["dashboard_says"],
            "lost": before["dashboard_says"],
            "doubled_count": crash_after.result["doubled"],
            "lost_count": crash_before.result["lost"],
            "crashes": crash_after.crashes,
        },
        "runs": runs,
        "before": BEFORE,
        "after": AFTER,
        "strips": STRIPS,
        "scorecard": scorecard_rows(),
        "learned": [{"title": title, "text": text} for title, text in LEARNED],
        "words": [{"term": term, "meaning": meaning} for term, meaning in WORDS.items()],
        "quiz": QUIZ,
        "still_wrong": STILL_WRONG,
        "next": NEXT,
        "numbers": {
            "notebooks": notebooks,
            "tests": _tests() if tests is None else tests,
            "drills": 4,
            "planted_cases_seen": 2,
            "planted_cases_fixed": 1,
            "words": len(WORDS),
            "lost_before": direct.result["lost"],
            "lost_after": filed.result["lost"],
            "wrong_minute": quiet.result["wrong_minute"],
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
    page.write_text(MARKER.sub(lambda m: m.group(1) + block + m.group(3), html, count=1), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    check = "--check" in (argv if argv is not None else sys.argv[1:])
    flow, recap = build(), build_recap()
    if check:
        stale = [p.name for p, new, old in ((PAGE, flow, page_data()), (RECAP_PAGE, recap, recap_page_data())) if new != old]
        if stale:
            print(f"Out of date: {', '.join(stale)}. Run: uv run python -m marigold_pipeline.flow_data")
            return 1
        print("Both pages are up to date.")
        return 0
    _write(PAGE, flow)
    _write(RECAP_PAGE, recap)
    print(f"Wrote {PAGE.name}: {len(flow['cases'])} cases, {sum(len(c['steps']) for c in flow['cases'])} steps.")
    print(f"Wrote {RECAP_PAGE.name}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
