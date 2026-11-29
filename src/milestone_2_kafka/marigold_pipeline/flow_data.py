"""Build the numbers shown on milestone_2_flow.html and milestone_2_recap.html.

The pages must never show a number typed by hand. This script plays the fixed stream through
Kafka and this milestone's real readers, with each drill, in a space of its own. It writes
down what happened, and puts that into the pages.

    uv run python -m marigold_pipeline.flow_data          write the pages' data
    uv run python -m marigold_pipeline.flow_data --check  fail if a page is out of date

It needs Kafka and Postgres: docker compose --profile m2 up -d. It takes about a minute.
It never touches the space `m2`, your own run.
"""

import json
import re
import subprocess
import sys
from functools import lru_cache
from pathlib import Path

from drills import plan
from generator import planted
from generator import play as stream
from generator.catalog import MERCHANTS, STREAM_START, money
from generator.generate import messages, transactions
from marigold_pipeline.config import COMMIT_EVERY, MILESTONE_DIR, PROJECT_DIR
from marigold_pipeline.pipeline import play

PAGE = MILESTONE_DIR / "milestone_2_flow.html"
RECAP_PAGE = MILESTONE_DIR / "milestone_2_recap.html"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)
SPACE = "m2_pages"

QUESTION = "How much money moved in the last minute, how old is that number, and can I trust it?"
WAS_WRONG = (
    "One file on one disk, one reader. A second team cannot read it. "
    "It cannot be made faster. If the disk dies, the events die."
)
STILL_WRONG = (
    "After any restart some transactions are counted twice. "
    "And one broken message stops its partition for ever."
)
NEXT = (
    "milestone 3, every transaction counted once. Retries, a dead-letter queue, "
    "and a reader for which the same transaction twice changes nothing."
)

# The words this milestone teaches. The meanings are the same as in GLOSSARY.md.
WORDS = {
    "Broker": "One Kafka server. It keeps partitions on its disk, and answers senders and readers.",
    "Topic": "A named stream of messages in Kafka. Here it is `transactions`.",
    "Partition": "One of the logs a topic is split into. Order is kept inside a partition, and nowhere else.",
    "Key": "A value sent with a message. The same key always goes to the same partition.",
    "Consumer group": "Readers with the same group name. Kafka gives each partition to one reader of the group.",
    "Rebalance": "Kafka hands the partitions out again, because a reader joined, left or died.",
    "Commit": "A reader tells Kafka how far it has counted. After a restart, reading starts from the last commit.",
    "Lag": "The number of messages in a partition that a group has not committed yet.",
    "Replication": "Every partition is kept on more than one broker. One copy is the leader, and the others follow.",
    "Acks": "What the sender waits for before it calls a message sent: nothing, the leader, or every copy that is in step.",
    "Retention": "The rule for how long a topic keeps its messages: by age, by size, or for ever.",
    "Compaction": "A topic that keeps only the newest message of every key.",
    "Batching": "The sender collects messages for a few milliseconds and sends them together, often compressed.",
}

STRIPS = ["Dead-letter queue", "Schema registry", "State and checkpoints", "Monitoring"]
BEFORE = {"phones": "sender", "transport": "a file: events.log", "processor": "one reader", "store": "SQLite", "dashboard": "a printed table"}
AFTER = {"phones": "sender, key = the wallet", "transport": "Kafka: 1 topic, 3 partitions, 2 brokers", "processor": "three readers, one group", "store": "Postgres", "dashboard": "Grafana"}

LEARNED = [
    ["Kafka is the file of milestone 1, copied, split and shared.", "A partition is a log. An offset is a place. A commit is saving the place. You knew all three before you started Kafka."],
    ["Order is kept inside one partition, and nowhere else.", "So everything that needs an order must have the same key. Here the key is the wallet."],
    ["A consumer group shares the work, and a rebalance moves it.", "When a reader joins or dies, its partitions go to another. Whatever was counted and not committed is counted again."],
    ["How often you commit is a price list.", "After every message: slow, and one message at risk. After every fifty: fast, and fifty at risk."],
    ["Lag is the health number.", "Where the log ends, less what the group has committed, per partition. Look at it before anything else."],
]

QUIZ = [
    {
        "question": "A customer adds $50.00 and pays $36.40 one second later. The dashboard shows their balance at -$34.60 for ten seconds. Nothing was lost, and nothing was counted twice. What happened?",
        "answer": "The two messages were in two partitions, and the reader of one partition was behind. Order is kept only inside a partition. The messages were sent with no key, so Kafka spread one wallet over all three partitions. Send them with the wallet as the key: then both are in the same partition, and they are read in the order they were sent.",
    },
    {
        "question": "A reader crashes. After the restart, 30 transactions are on the dashboard twice. In milestone 1 a crash cost one. A teammate wants to commit after every message again. What do you tell them?",
        "answer": "That it is a trade, and to measure it. The reader commits every 50 messages, because a commit is a call to Kafka over the network. Committing every message brings the cost of a crash back to 1, and makes every message slower. And 1 is still not 0: the real fix is a reader for which the same transaction twice changes nothing. That is milestone 3.",
    },
    {
        "question": "At 12:27 one third of the dashboard stops moving. The other two thirds are fine. The lag of partition 0 grows, and the lag of partitions 1 and 2 is zero. What do you look for?",
        "answer": "One message in partition 0 that the reader cannot read. The reader fails on it, is started again, reads from its last commit, and fails on the same message again. Everything behind it waits: 254 transactions by the end of the day. Restarting does not help, and it counts the messages before it again each time. The partition needs a way to set that one message aside.",
    },
]


def clock(moment) -> str:
    return moment.strftime("%H:%M:%S")


def ms(moment) -> int:
    """A moment as milliseconds since 11:30:00, the start of the stream."""
    return round((moment - STREAM_START).total_seconds() * 1000)


def by_id(transaction_id: str):
    return next(t for t in messages() if t.transaction_id == transaction_id)


def counts(result: dict) -> dict:
    return {"lost": result["lost"], "doubled": result["doubled"], "wrong_minute": result["wrong_minute"]}


def watched(keyed: bool, drill) -> dict:
    """Play the whole stream once. Keep, for every crash, how much the reader had counted and not committed."""
    committed: dict[int, int] = {}  # partition -> the last committed offset
    last: dict[int, int] = {}  # partition -> the offset after the last counted message
    first_seen: dict[str, dict] = {}  # transaction_id -> where it was the first time it was counted
    crashes: list[dict] = []

    def watch(what: str, **d) -> None:
        if what == "counted":
            last[d["partition"]] = d["offset"] + 1
            first_seen.setdefault(d["event"]["transaction_id"], {"partition": d["partition"], "offset": d["offset"]})
        elif what == "committed":
            committed.update(d["offsets"])
        elif what == "crashed":
            partition = int(d["reader"].split("-")[1]) - 1
            crashes.append(
                {
                    "on": d["why"],  # for a drill's crash: the transaction it happened on
                    "partition": partition,
                    "counted_up_to": last.get(partition, 0),
                    "committed": committed.get(partition, 0),
                    "read_again": last.get(partition, 0) - committed.get(partition, 0),
                    "why": d["why"],
                }
            )

    run = play(keyed, drill, where=SPACE, watch=watch)
    return {"run": run, "crashes": crashes, "where": first_seen}


def risk_team_reads() -> int:
    """A second team reads the same topic with a group of its own, into a store of its own. How many does it get?"""
    from types import SimpleNamespace

    import psycopg

    from marigold_pipeline import kafka_tools
    from marigold_pipeline.config import STORE, Space
    from marigold_pipeline.reader import KafkaReader
    from marigold_pipeline.store import make_tables

    risk = SimpleNamespace(topic=Space(SPACE).topic, group=f"risk.{SPACE}", schema=f"{SPACE}_risk")
    kafka_tools.forget_group(risk.group)
    make_tables(STORE, risk.schema, empty=True)
    reader = KafkaReader(risk, "risk-reader", partitions=(0, 1, 2))
    try:
        return reader.read_new()
    finally:
        reader.close()
        kafka_tools.forget_group(risk.group)
        with psycopg.connect(STORE, autocommit=True) as db:
            db.execute(f'DROP SCHEMA IF EXISTS "{risk.schema}" CASCADE')


def measured(milestone: int, name: str) -> dict:
    """One row of the scorecard, as it was measured. A page never measures again: it reads the file."""
    rows = json.loads(SCORECARD.read_text())["rows"]
    return next(r for r in rows if r["milestone"] == milestone and r["name"] == name)


@lru_cache(maxsize=1)
def facts() -> dict:
    """Every run of this milestone, played once. Both pages take their numbers from here."""
    quiet = watched(True, plan.NO_DRILL)
    risk = risk_team_reads()  # right after the quiet run, while its topic is still there
    return {
        "quiet": quiet,
        "risk": risk,
        "no_key": watched(False, plan.stop_one_reader()),
        "key": watched(True, plan.stop_one_reader()),
        "stop": watched(True, plan.stop_the_reader()),
        "crash": watched(True, plan.crash_the_reader()),
        "join": watched(True, plan.a_reader_joins()),
        "broken": watched(True, plan.a_broken_message()),
    }


# ---- A close-up is a short strip of one partition: eight cells, a marker, and some labels ----

CELLS = 8


def tape(tones: dict[int, str] | None = None, head: int = CELLS, labels: dict[int, str] | None = None) -> dict:
    cells = [""] * CELLS
    for slot, tone in (tones or {}).items():
        cells[slot] = tone
    return {"cells": cells, "head": head, "labels": [{"slot": s, "text": t} for s, t in (labels or {}).items()]}


def step(caption: str, tapes: list[dict], readers: list[str], shows: dict, dots: list | None = None, **more) -> dict:
    """One step of a close-up. `more` may hold: names (of the readers), note (a line under the log), note_tone,
    and store_gone."""
    return {"caption": caption, "tapes": tapes, "readers": readers, "shows": shows, "dots": dots or [], **more}


def shows(title: str, value: str, sub: str, tone: str = "") -> dict:
    return {"title": title, "value": value, "sub": sub, "tone": tone}


def order_steps(keyed: bool) -> list[dict]:
    """Wallet W090: a top-up of $50.00, and 1.2 seconds later a payment of $36.40."""
    run = facts()["key" if keyed else "no_key"]["run"]
    top_up, payment = by_id("W090-0003"), by_id("W090-0004")
    before = sum(t.balance_change_cents for t in transactions() if t.wallet_id == "W090" and t.happened_at < top_up.happened_at)
    p_top, p_pay = run.partition_of[top_up.transaction_id], run.partition_of[payment.transaction_id]
    after_pay, final = before - payment.amount_cents, before + top_up.amount_cents - payment.amount_cents
    up, pay = f"top-up {money(top_up.amount_cents)}", f"pays {money(payment.amount_cents)}"
    wallet = "Wallet W090 on the dashboard"
    running = ["running"] * 3

    def tapes(marks: dict[int, tuple[dict, int, dict]]) -> list[dict]:
        return [tape(*marks[p]) if p in marks else tape() for p in range(3)]

    if not keyed:
        down = ["stopped" if p == p_top else "running" for p in range(3)]
        return [
            step(
                f"Wallet W090 has {money(before)}. At 12:12:03 its customer adds {money(top_up.amount_cents)}. At 12:12:04 they pay {money(payment.amount_cents)}. "
                f"The sender uses no key, so the two messages go to two partitions: {p_top} and {p_pay}.",
                tapes({p_top: ({7: "focus"}, 7, {7: up}), p_pay: ({7: "focus"}, 7, {7: pay})}), running,
                shows(wallet, money(before), "before the two messages"),
            ),
            step(
                f"The reader of partition {p_top} is stopped for ten seconds. A restart, a new version, a slow disk: it happens. The top-up waits in partition {p_top}.",
                tapes({p_top: ({7: "wait"}, 7, {7: up}), p_pay: ({7: "focus"}, 7, {7: pay})}), down,
                shows(wallet, money(before), "the top-up is waiting"),
            ),
            step(
                f"The reader of partition {p_pay} is running. It counts the payment. The top-up that paid for it has not been counted. "
                f"{money(before)} less {money(payment.amount_cents)}: the balance is {money(after_pay)}.",
                tapes({p_top: ({7: "wait"}, 7, {7: up}), p_pay: ({7: "bad"}, 8, {7: pay})}), down,
                shows(wallet, money(after_pay), "below zero. A wallet is never below zero", "bad"), [{"lane": p_pay, "bad": True}],
            ),
            step(
                f"Ten seconds later the reader of partition {p_top} is back. It counts the top-up. The balance is {money(final)}: the right number. "
                "Nothing was lost, and nothing was counted twice. Only the order was wrong.",
                tapes({p_top: ({7: "good"}, 8, {7: up}), p_pay: ({7: "bad"}, 8, {7: pay})}), running,
                shows(wallet, money(final), f"right now. It was at {money(after_pay)} for ten seconds", "bad"), [{"lane": p_top, "bad": False}],
            ),
            step(
                f"Order is kept inside one partition, and nowhere else. With no key, one wallet is in all three. "
                f"On this run the store saw {len(run.below_zero)} of 120 wallets below zero.",
                tapes({p_top: ({7: "good"}, 8, {7: up}), p_pay: ({7: "bad"}, 8, {7: pay})}), running,
                shows("Wallets seen below zero", str(len(run.below_zero)), "of 120, with no key", "bad"),
            ),
        ]
    assert p_top == p_pay
    down = ["stopped" if p == p_top else "running" for p in range(3)]
    return [
        step(
            f"The same two messages. Now the sender gives each message a key: the wallet, W090. Kafka's rule turns the key into a partition, "
            f"and the same key always gives the same one. Both messages go to partition {p_top}.",
            tapes({p_top: ({6: "focus", 7: "focus"}, 6, {6: up, 7: pay})}), running,
            shows(wallet, money(before), "before the two messages"),
        ),
        step(
            f"The reader of partition {p_top} is stopped for the same ten seconds. Both messages wait, one behind the other. No other reader can take one of them.",
            tapes({p_top: ({6: "wait", 7: "wait"}, 6, {6: up, 7: pay})}), down,
            shows(wallet, money(before), "both are waiting, in order"),
        ),
        step(
            f"The reader is back. It reads its partition from where it stopped: the top-up first. The balance is {money(before + top_up.amount_cents)}.",
            tapes({p_top: ({6: "good", 7: "wait"}, 7, {6: up, 7: pay})}), running,
            shows(wallet, money(before + top_up.amount_cents), "the top-up is counted first", "good"), [{"lane": p_top, "bad": False}],
        ),
        step(
            f"Then the payment. The balance is {money(final)}, and it was never below zero. The dashboard was ten seconds late for this wallet. It was never wrong.",
            tapes({p_top: ({6: "good", 7: "good"}, 8, {6: up, 7: pay})}), running,
            shows(wallet, money(final), "never below zero", "good"), [{"lane": p_top, "bad": False}],
        ),
        step(
            "One wallet, one partition, one order. On this run no wallet went below zero because of order. "
            "Two different wallets can still be counted in any order, and nobody can see that.",
            tapes({p_top: ({6: "good", 7: "good"}, 8, {6: up, 7: pay})}), running,
            shows("Wallets below zero because of order", str(len([w for w in run.below_zero if w != "W011"])), "of 120, with the wallet as the key", "good"),
        ),
    ]


def crash_steps() -> list[dict]:
    """The reader of one partition crashes between counting and committing. The biggest of the three crashes."""
    seen = facts()["crash"]
    crash = max(seen["crashes"], key=lambda c: c["read_again"])
    victim, partition = by_id(crash["on"]), crash["partition"]
    again, total = crash["read_again"], sum(c["read_again"] for c in seen["crashes"])
    did = {"top_up": "adds", "payment": "pays", "refund": "gets back"}[victim.kind]
    what = f"{victim.wallet_id} {did} {money(victim.amount_cents)}"
    label = f"offset {crash['counted_up_to'] - 1}: {what}"
    wallet = "Counted twice, so far"

    def states(state: str) -> list[str]:
        return [state if p == partition else "running" for p in range(3)]

    def tapes(tones, head, labels=None):
        return [tape(tones, head, labels) if p == partition else tape() for p in range(3)]

    done, since = {s: "good" for s in range(3)}, range(3, 8)
    return [
        step(
            f"The reader of partition {partition} counts every message as it arrives. It last told Kafka how far it had got at message {crash['committed']} "
            "of this partition. Kafka calls that number an offset.",
            tapes(done, 3, {2: f"committed: {crash['committed']}"}), states("running"),
            shows(wallet, "0", "in this crash"),
        ),
        step(
            f"Since that commit it has counted {again} more messages. They are in the store. Kafka does not know: the reader has not said so yet.",
            tapes({**done, **{s: "focus" for s in since}}, 3, {2: f"committed: {crash['committed']}", 7: label}), states("running"),
            shows("Counted, and not committed", str(again), "messages in this partition"),
        ),
        step(
            f"The reader crashes on the last of them: {what}. A crash does not get to commit.",
            tapes({**done, **{s: "focus" for s in since}}, 3, {2: f"committed: {crash['committed']}", 7: label}), states("crashed"),
            shows("Counted, and not committed", str(again), "and now the reader is gone", "bad"),
        ),
        step(
            f"The reader is started again. It asks Kafka where it was. Kafka says: offset {crash['committed']}. So it reads from there.",
            tapes({**done, **{s: "wait" for s in since}}, 3, {2: f"committed: {crash['committed']}"}), states("running"),
            shows(wallet, "0", "it is about to read them again"),
        ),
        step(
            f"All {again} messages are counted a second time. In milestone 1 a crash cost 1 transaction. The drill has three crashes: {total} transactions are counted twice.",
            tapes({**done, **{s: "bad" for s in since}}, 8, {7: f"{again} counted twice"}), states("running"),
            shows(wallet, str(again), f"in this crash. {total} in the three crashes of the drill", "bad"), [{"lane": partition, "bad": True}],
        ),
    ]


def broken_steps() -> list[dict]:
    """One message is cut off. The reader of its partition can never get past it."""
    seen = facts()["broken"]
    run, _cut = seen["run"], stream.broken()
    partition = run.gave_up_on[0]
    crashes = [c for c in seen["crashes"] if c["partition"] == partition]
    title = "Never counted, in this partition"

    def states(state: str) -> list[str]:
        return [state if p == partition else "running" for p in range(3)]

    def tapes(tones, head, labels=None):
        return [tape(tones, head, labels) if p == partition else tape() for p in range(3)]

    behind = {s: "wait" for s in range(5, 8)}
    return [
        step(
            f"At 12:27:07 a phone sends a payment, and the message is cut off in the middle. It is {planted.BROKEN_KEEPS_CHARACTERS} characters of JSON with no end. "
            f"Its key is still the wallet, so it lands in partition {partition}, like every message of that wallet.",
            tapes({4: "bad"}, 4, {4: "not valid JSON"}), states("running"),
            shows(title, "0", "so far"),
        ),
        step(
            "The reader of that partition takes the message, and cannot read it. It has no answer to that, so it stops. That is a crash.",
            tapes({4: "bad"}, 4, {4: "not valid JSON"}), states("crashed"),
            shows(title, "0", "the reader is down", "bad"),
        ),
        step(
            f"It is started again. It reads from its last commit, counts {crashes[0]['read_again']} messages a second time, reaches the same message, and crashes again. "
            f"The operator tries {len(crashes) - 1} times. Every try counts those messages again.",
            tapes({**{s: "bad" for s in range(1, 4)}, 4: "bad"}, 1, {1: f"committed: {crashes[0]['committed']}", 4: "not valid JSON"}), states("crashed"),
            shows("Counted again, by restarting", str(run.counted_again), "and the reader is still down", "bad"),
        ),
        step(
            "Meanwhile the phones keep sending. Every message of this partition lands behind the broken one, and waits. The other two partitions are fine: two thirds of the dashboard look healthy.",
            tapes({**{s: "bad" for s in range(1, 4)}, 4: "bad", **behind}, 4, {4: "not valid JSON", 7: "waiting, for ever"}), ["stopped" if p == partition else "running" for p in range(3)],
            shows(title, "…", "and growing", "bad"),
        ),
        step(
            f"At the end of the day {run.never_counted} transactions were never counted. One message that is {planted.BROKEN_KEEPS_CHARACTERS} characters long stopped a third of the dashboard.",
            tapes({**{s: "bad" for s in range(1, 4)}, 4: "bad", **behind}, 4, {4: "not valid JSON", 7: f"{run.never_counted - 1} behind it"}), ["stopped" if p == partition else "running" for p in range(3)],
            shows(title, str(run.never_counted), "transactions, by 13:00", "bad"),
        ),
    ]


# ---- Why Kafka at all: the file of milestone 1, broken three ways --------------------------------


def busiest_minute() -> int:
    """The most messages the phones sent in one minute of the day, worked out from the stream."""
    per_minute: dict[str, int] = {}
    for m in messages():
        at = m.sent_time.strftime("%H:%M")
        per_minute[at] = per_minute.get(at, 0) + 1
    return max(per_minute.values())


def why() -> dict:
    """The numbers of the three problems of the file, and of Kafka's three answers. All from this project."""
    f = facts()
    plain = stream.stream(())  # the stream of milestone 1: no payment sent twice
    at = planted.at(12, 30)
    morning = [m for m in plain if m.sent_time < at]
    paid = sum(t.amount_cents for t in transactions() if t.kind == "payment" and t.sent_time < at)
    broker = measured(2, "stop_broker")
    return {
        "at": "12:30",
        "lines": len(morning),
        "kb": round(sum(len(m.text.encode()) + 1 for m in morning) / 1000),
        "paid": money(paid),
        "wallets": len({m.wallet_id for m in morning}),
        "all": len(plain),
        "busiest": busiest_minute(),
        "one_reader_holds": measured(1, "holds")["value"],
        "one_reader_falls_at": measured(1, "falls_behind_at")["value"],
        "two_readers_count": 2 * len(plain),
        "broker_lost": broker["lost"],
        "broker_doubled": broker["doubled"],
        "broker_note": broker["note"],
        "three_readers": measured(2, "backlog")["value"],
        "one_reader": measured(2, "backlog_one")["value"],
        "risk_read": f["risk"],
        "sent": f["quiet"]["run"].sent,
    }


def disk_steps() -> list[dict]:
    w = why()
    full = {s: "good" for s in range(CELLS)}
    gone = {s: "gone" for s in range(CELLS)}
    return [
        step(
            f"It is {w['at']}. In one hour the phones have sent {w['lines']:,} messages: every top-up and every payment of {w['wallets']} customers, "
            f"{w['paid']} paid in shops. All of them are lines of one file, events.log, {w['kb']} kB on the laptop's disk. The dashboard is right.",
            [tape(full, CELLS, {3: f"{w['lines']:,} lines"})], ["running"],
            shows("Copies of this hour's payments", "1", "one file, on one disk"),
        ),
        step(
            "The disk fails. Or the laptop is lost, or somebody deletes the wrong folder. The file is on that disk. So is the store, the small database the dashboard reads.",
            [tape(gone, -1, {3: "the disk has failed"})], ["crashed"],
            shows("Copies of this hour's payments", "0", "the file was the only one", "bad"),
            note="no file, no store", store_gone=True,
        ),
        step(
            "A new machine is started, with the same two scripts. The reader starts at the top of a new, empty file. The store is empty too: "
            "money per minute from 11:30 to 12:30, and every customer's balance, are gone.",
            [tape({}, 0, {3: "a new, empty file"})], ["running"],
            shows("Transactions that can be counted again", "0", f"of {w['lines']:,}. There is nothing to read them from", "bad"),
            note="a new disk: nothing on it", store_gone=True,
        ),
        step(
            f"The phones keep sending, and the new lines are counted. But the first hour is lost for good: {w['lines']:,} transactions, {w['paid']}. "
            "Nobody can replay them, because no other program ever kept them. What was missing: a second copy, on another machine.",
            [tape({5: "good", 6: "good", 7: "good"}, CELLS, {6: "from 12:30 only"})], ["running"],
            shows("Lost for good", f"{w['lines']:,}", f"transactions, {w['paid']}", "bad"),
            note="we need: a second copy, on another machine",
        ),
    ]


def busy_steps() -> list[dict]:
    w = why()
    full = {s: "good" for s in range(CELLS)}
    twice = {s: "bad" for s in range(CELLS)}
    names = ["READER 1", "READER 2"]
    return [
        step(
            f"One reader counts every line. Today that is enough: the busiest minute of the day has {w['busiest']} messages. "
            "But a sale day, or ten times the customers, can be more than one reader can count. The obvious fix is a second reader.",
            [tape(full, CELLS), tape({}, -1)], ["running", "stopped"],
            shows("Messages in the busiest minute", str(w["busiest"]), "today one reader is enough"),
            names=names, note="one file, one reader",
        ),
        step(
            "So start a second reader, to share the work. It is a second copy of the same script. It has a place of its own, and a new place starts at line 1.",
            [tape(full, CELLS), tape(full, 0)], ["running", "running"],
            shows("Readers", "2", "on the same file"),
            names=names, note="two readers, one file",
        ),
        step(
            "Reader 2 reads every line that reader 1 has already counted, and counts it again. A file cannot say \"this line is yours, that line is mine\". "
            f"Each reader reads all of it: the day's {w['all']:,} transactions are counted {w['two_readers_count']:,} times.",
            [tape(twice, CELLS), tape(twice, CELLS)], ["running", "running"],
            shows("Counted", f"{w['two_readers_count']:,}", f"for {w['all']:,} transactions: every one twice", "bad"),
            names=names, note="both readers read every line",
        ),
        step(
            "To share the work, the readers must split the lines between them, and keep every customer's lines together, or a payment can be counted before its top-up. "
            "You would have to write that yourself, for every program that ever reads this file. What was missing: a log that is split into parts, one reader per part.",
            [tape({s: "good" for s in range(0, 8, 2)} | {s: "wait" for s in range(1, 8, 2)}, CELLS), tape({}, -1)], ["running", "stopped"],
            shows("Readers that can share one file", "1", "a second one only counts again", "bad"),
            names=names, note="we need: parts, and one reader per part",
        ),
    ]


def team_steps() -> list[dict]:
    full = {s: "good" for s in range(CELLS)}
    names = ["DASHBOARD", "RISK TEAM"]
    return [
        step(
            "The risk team wants every payment too: they look for a wallet that spends a lot in a few minutes. They do not want a copy from us. "
            "They want the same events, as they happen.",
            [tape(full, CELLS), tape({}, -1)], ["running", "stopped"],
            shows("Teams reading the payments", "1", "the dashboard"),
            names=names, note="one file, and a second team that wants it",
        ),
        step(
            "If the risk reader shares our saved place, both readers move the same place forward. Each line goes to whichever reader gets there first: "
            "the dashboard misses every line the risk team took, and the other way round.",
            [tape({s: ("good" if s % 2 else "wait") for s in range(CELLS)}, 4), tape({}, 4)], ["running", "running"],
            shows("Each line is counted by", "one team", "never by both", "bad"),
            names=names, note="one place, shared: they take lines from each other",
        ),
        step(
            "So the risk team needs a place of its own. But then its program runs on our machine and reads our file: it slows our reader, and a mistake in its code can delete the file. "
            "Or we copy the file to them every night, and they see yesterday. What is missing: one log that many teams can read, each from its own place.",
            [tape(full, CELLS), tape(full, 1)], ["running", "running"],
            shows("Teams that can read it safely", "1", "a second team is a risk to the first", "bad"),
            names=names, note="we need: one log, and a place per team",
        ),
    ]


def answer_steps() -> list[dict]:
    w = why()
    full = [tape({s: "good" for s in range(CELLS)}, CELLS) for _ in range(3)]
    running = ["running"] * 3
    return [
        step(
            f"Problem 1, the disk. Every partition is kept on two brokers: two servers, in real life two machines. In this milestone's drill, broker 2 is stopped while the whole stream plays. "
            f"Broker 1 already has a copy of every partition, and takes over. Lost: {w['broker_lost']}.",
            full, running,
            shows("Lost, with a broker stopped", str(w["broker_lost"]), "measured: uv run python -m drills.stop_the_broker --milestone 2", "good"),
            note="broker 2 stopped: broker 1 has a copy of every partition", note_tone="good",
        ),
        step(
            f"Problem 2, one reader. The topic is split into three partitions. Each reader has its own partition and its own place, so no message is counted twice. "
            f"With 30,000 messages waiting, one reader counts {w['one_reader']:,} a second. Three readers count {w['three_readers']:,}.",
            full, running,
            shows("Three readers count", f"{w['three_readers']:,} a second", f"one reader: {w['one_reader']:,}. Measured on this laptop", "good"),
            note="three partitions: one reader for each", note_tone="good",
        ),
        step(
            f"Problem 3, a second team. The risk team starts a reader with another group name. Kafka keeps a place for every group. "
            f"On this page's own run their reader read all {w['risk_read']:,} messages from the start, into a store of their own. The dashboard's readers did not notice.",
            full, running,
            shows("Read by the risk team", f"{w['risk_read']:,}", f"of {w['sent']:,}, from the start, from its own place", "good"),
            note="one log, a place per group", note_tone="good",
        ),
        step(
            "That is Kafka: the log you built in milestone 1, with three things added. A copy on a second machine. Parts, with one reader per part. A place per group, kept by Kafka. "
            "It costs something: four containers, where there were none. The next parts show what it does not fix.",
            full, running,
            shows("What it costs", f"{measured(2, 'containers')['value']} containers", f"{measured(2, 'memory')['value']:,} MB of memory, where milestone 1 used {measured(1, 'memory')['value']:,} MB"),
        ),
    ]


def chapters() -> list[dict]:
    quiet = {"from": ms(planted.at(12, 2)), "to": ms(planted.at(12, 13)), "speed": 6, "loop": True}
    return [
        {
            "id": "was", "tone": "story", "scene": "file", "mode": "run", **quiet, "kicker": "Where we are",
            "title": "Milestone 1 works, on one laptop",
            "text": "This is where milestone 1 ended. Marigold Pay's money moves from the phones to the dashboard through two scripts and one file. "
            "On a quiet day it is right: lost 0, counted twice 0. The next three parts break it in the three ways a real company breaks it.",
            "points": [
                "A disk fails.",
                "It gets busy, and one reader is not enough.",
                "A second team wants the same events.",
            ],
            "words": [],
        },
        {
            "id": "disk", "tone": "fault", "scene": "file", "mode": "closeup", "kicker": "Problem 1",
            "title": "The disk fails, and the day's money is gone",
            "text": "The file is the only copy of every payment. Watch what one dead disk costs, in four steps.",
            "issue": "All of the day's payments are in one file, on one disk. If that disk dies, they are gone, and nothing can count them again.",
            "fix": "Kafka keeps every partition on two brokers. One can stop, and nothing is lost: part 6, step 1.",
            "points": [], "words": [], "steps": disk_steps(),
        },
        {
            "id": "busy", "tone": "fault", "scene": "file2", "mode": "closeup", "kicker": "Problem 2",
            "title": "One reader is not enough, and a second one counts everything again",
            "text": "When it gets busy, the obvious fix is a second reader. Watch what it does to a file.",
            "issue": "When one reader cannot keep up, a second reader does not help: on a file it reads every line again, so every payment is counted twice.",
            "fix": "Kafka splits the log into partitions, and gives each reader of a group its own. Three readers share the work, and nothing is counted twice: part 6, step 2.",
            "points": [], "words": [], "steps": busy_steps(),
        },
        {
            "id": "team", "tone": "fault", "scene": "file2", "mode": "closeup", "kicker": "Problem 3",
            "title": "A second team wants the same payments",
            "text": "The risk team needs every payment as it happens. A file gives them two bad choices.",
            "issue": "With one file and one saved place, the two teams either take lines from each other, or the risk team runs its code against our file, on our machine.",
            "fix": "Kafka keeps a separate place for every group of readers. The risk team reads everything from its own place, and ours does not move: part 6, step 3.",
            "points": [], "words": [], "steps": team_steps(),
        },
        {
            "id": "kafka", "tone": "fix", "scene": "kafka", "mode": "run", **quiet, "kicker": "So: Kafka",
            "title": "A log with a second copy, parts, and a place per group",
            "text": "The three problems ask for three things: a copy on a second machine, a log split into parts with one reader per part, and a place for every team. "
            "Kafka is exactly that: the log of milestone 1, run by servers called brokers. Watch it run the same lunchtime.",
            "points": [
                "The log is called a topic. It is split into three partitions, and each partition is kept on two brokers.",
                "Three readers form one consumer group. Kafka gives each of them one partition.",
                "Each group has its own place in every partition. Kafka keeps it, and calls it an offset.",
            ],
            "words": ["Broker", "Topic", "Partition", "Consumer group", "Replication"],
        },
        {
            "id": "answers", "tone": "fix", "scene": "kafka", "mode": "closeup", "kicker": "The proof",
            "title": "The three problems, on Kafka",
            "text": "Each of the three problems, run again on this project's own Kafka, and measured.",
            "points": [], "words": [], "steps": answer_steps(),
        },
        {
            "id": "no_key", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "New fault 1", "sender": "send, no key", "subtitle": "one customer, close up",
            "title": "With no key, a payment is counted before its top-up",
            "text": "Three partitions are read by three readers, each at its own speed. So nobody can say which of two messages in two partitions is counted first. "
            "Follow one customer through it, in five slow steps.",
            "issue": "Kafka keeps order only inside one partition. With no key, a customer's top-up and payment can land in two partitions, the payment is counted first, and the balance shows below zero.",
            "fix": "Send every message with the wallet as its key. All of one wallet's messages then go to one partition, in order: part 8.",
            "points": [], "words": [], "steps": order_steps(False),
        },
        {
            "id": "key", "tone": "fix", "scene": "kafka", "mode": "closeup", "kicker": "The fix", "subtitle": "one customer, close up",
            "title": "The wallet is the key",
            "text": "The business needs one order only: the order of one wallet. So the sender gives every message its wallet as a key. Follow the same customer again.",
            "points": [], "words": ["Key"], "steps": order_steps(True),
        },
        {
            "id": "crash", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "New fault 2",
            "title": "A crash now reads up to fifty again",
            "text": "For every message the reader does two things: it counts it, and now and then it tells Kafka how far it has got. Telling Kafka is called a commit. "
            "It happens once every 50 messages, because each commit is a call over the network.",
            "issue": f"After a crash the reader starts again from its last commit, so it counts again everything since then: {facts()['crash']['run'].result['doubled'] - 1} payments twice in three crashes, where milestone 1 counted {measured(1, 'crash_reader')['doubled']}.",
            "fix": "Not fixed in this milestone. A commit after every message is slower, and a crash can still count one twice. Milestone 3 makes counting twice harmless.",
            "points": [], "words": ["Commit", "Lag"], "steps": crash_steps(),
        },
        {
            "id": "broken", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "New fault 3",
            "title": "One broken message stops a partition for ever",
            "text": "A partition is read in order, one message after the other. That is what keeps a wallet right. It also means: a message that cannot be read stands in the way of everything behind it.",
            "issue": f"The reader stops on the broken message at every restart, so every payment behind it in that partition is never counted: {facts()['broken']['run'].never_counted:,} by the end of the day.",
            "fix": "Not fixed in this milestone. Milestone 3 moves a message like this aside, into a dead-letter queue, so the rest can be counted.",
            "points": [], "words": [], "steps": broken_steps(),
        },
    ]


# How much freshness may move and still be "about the same". The phone alone takes up to 0.9 s to send.
ABOUT_THE_SAME_SECONDS = 0.2


def _verdict(before, after) -> dict:
    """For a number where less is better. Worked out here, never typed on the page."""
    if after == before:
        return {"word": "the same", "tone": "same"}
    return {"word": "better", "tone": "good"} if after < before else {"word": "worse: the price", "tone": "bad"}


def changed() -> list[dict]:
    """What Kafka changed: the payments lead's question, answered by milestone 1 and by milestone 2.

    Every value is a scorecard row, or a count from this page's own runs. A pair is shown only
    when both sides were measured the same way: the steady speeds were measured with different
    steps, so they are left out.
    """
    one = lambda name: measured(1, name)  # noqa: E731
    two = lambda name: measured(2, name)  # noqa: E731
    new = {"word": "new with Kafka", "tone": "good"}
    crash = facts()["crash"]["run"].result["doubled"] - 1  # the drill's total, less the payment the app sends twice
    gap = two("middle")["value"] - one("middle")["value"]
    lines = [
        {
            "ask": "On a normal day, is the number right?",
            "before": f"lost {one('lost')['value']} · wrong minute {one('wrong_minute')['value']}",
            "after": f"lost {two('lost')['value']} · wrong minute {two('wrong_minute')['value']}",
            "verdict": _verdict((one("lost")["value"], one("wrong_minute")["value"]), (two("lost")["value"], two("wrong_minute")["value"])),
            "problem": f"Both are right on a quiet day. The {one('wrong_minute')['value']} are payments from two phones that were offline: they land in the minute they arrive.",
            "fix": f"Still {two('wrong_minute')['value']}: milestone 5 fixes them. Also {two('doubled')['value']} counted twice, because the app now sends one payment twice: milestone 3 fixes that.",
        },
        {
            "ask": "Is a payment ever counted before the top-up that paid for it?",
            "before": "one reader, one file: always in order",
            "after": f"{two('order')['value']} wallets",
            "verdict": new,
            "problem": "No problem yet: one reader read one file from the top. Three partitions bring it: a payment can be counted before its top-up (part 7).",
            "fix": "The wallet is the key, so all of one wallet's messages go to one partition, in order (part 8).",
        },
        {
            "ask": "How old is the number?",
            "before": f"half within {one('middle')['value']} s",
            "after": f"half within {two('middle')['value']} s",
            "verdict": {"word": "about the same", "tone": "same"} if abs(gap) <= ABOUT_THE_SAME_SECONDS else _verdict(one("middle")["value"], two("middle")["value"]),
            "problem": "From the tap on the phone to the store. Most of it is the phone itself.",
            "fix": f"Kafka adds {gap:.2f} s in the middle: the same, within the {ABOUT_THE_SAME_SECONDS} s a phone's own delay varies.",
        },
        {
            "ask": "A server that holds the log stops. Is money lost?",
            "before": "one file on one disk: not drilled",
            "after": f"lost {two('stop_broker')['lost']}",
            "verdict": new,
            "problem": "The payments are one file on one disk. If that disk dies, they are gone (part 2).",
            "fix": "Every partition is kept on two brokers. Broker 2 was stopped while the stream played, and broker 1 took over. Both run on this laptop, so no disk was broken.",
        },
        {
            "ask": "30,000 messages are waiting. Can more readers share the work?",
            "before": "no",
            "after": f"3 readers: {two('backlog')['value']:,} a second",
            "verdict": new,
            "problem": "A second reader on a file reads every line again, so everything is counted twice (part 3).",
            "fix": f"Each reader gets its own partitions. One reader alone counts {two('backlog_one')['value']:,} a second (part 6).",
        },
        {
            "ask": "Can a second team read the same payments?",
            "before": "not safely",
            "after": f"read all {facts()['risk']:,}",
            "verdict": new,
            "problem": "With one saved place, two teams take lines from each other. With two, the risk team runs against our file (part 4).",
            "fix": "Kafka keeps a place for every group. The risk team read the whole topic from its own place, and ours did not move (part 6).",
        },
        {
            "ask": "All readers stop for 10 seconds. Is money lost?",
            "before": f"lost {one('stop_reader')['lost']}",
            "after": f"lost {two('stop_reader')['lost']}",
            "verdict": _verdict(one("stop_reader")["lost"], two("stop_reader")["lost"]),
            "problem": "The file kept what the reader missed.",
            "fix": "Kafka keeps it too.",
        },
        {
            "ask": "A reader crashes 3 times. How many are counted twice?",
            "before": f"{one('crash_reader')['doubled']}",
            "after": f"{crash}",
            "verdict": _verdict(one("crash_reader")["doubled"], crash),
            "problem": "The reader saved its place after every message, so a crash counted at most one again.",
            "fix": f"Now it tells Kafka its place once every {COMMIT_EVERY} messages, because that is faster (notebook 5 measures it). A crash counts again everything since then (part 9). Milestone 3 makes counting twice harmless.",
        },
        {
            "ask": "One message cannot be read. Is the rest counted?",
            "before": "no such message yet",
            "after": f"{two('broken_message')['lost']:,} never counted",
            "verdict": {"word": "still wrong", "tone": "bad"},
            "problem": "Milestone 2 is the first to send a message that cannot be read.",
            "fix": "Its reader stops on it at every start, and everything behind it in that partition waits for ever (part 10). Milestone 3 fixes it.",
        },
        {
            "ask": "What does it use on this laptop?",
            "before": f"{one('memory')['value']:,} MB, no containers",
            "after": f"{two('memory')['value']:,} MB, {two('containers')['value']} containers",
            "verdict": _verdict(one("memory")["value"], two("memory")["value"]),
            "problem": "One reader, with the store inside it.",
            "fix": "Two brokers, Postgres, Grafana, and three readers. The second broker is the copy that lost nothing above.",
        },
        {
            "ask": "What would it cost in a cloud, per month?",
            "before": f"about ${one('cloud')['value']:,.2f}",
            "after": f"about ${two('cloud')['value']:,.2f}",
            "verdict": _verdict(one("cloud")["value"], two("cloud")["value"]),
            "estimate": True,
            "problem": "An estimate, not measured: one small server.",
            "fix": "Four small servers: two brokers, the store and board, the readers. Prices read on " + two("cloud")["date"] + ".",
        },
        {
            "ask": "What must the person on call check?",
            "before": f"{one('on_call')['value']} things",
            "after": f"{two('on_call')['value']} things",
            "verdict": _verdict(one("on_call")["value"], two("on_call")["value"]),
            "problem": "Is the reader running? How far behind is it? Is the disk full?",
            "fix": "Also every broker, both copies of every partition, every reader of the group, and the store. Each new part can fail on its own.",
        },
    ]
    return lines


def scorecard_rows() -> list[dict]:
    """Milestone 2's rows of the scorecard, as measured. They are read, not measured again."""
    if not SCORECARD.exists():
        return []
    rows = json.loads(SCORECARD.read_text())["rows"]
    keep = ("factor", "name", "label", "value", "unit", "kind", "note", "command")
    return [{k: row.get(k) for k in keep} for row in rows if row["milestone"] == 2]


@lru_cache(maxsize=1)
def _built() -> str:
    f = facts()
    names = sorted(MERCHANTS)
    categories = ["", "cafe", "groceries", "pharmacy", "restaurant", "transport"]
    partition_of = f["quiet"]["run"].partition_of
    data = {
        "milestone": 2,
        "of": 7,
        "title": "Kafka: one log, many readers",
        "lede": "Milestone 1 works on one laptop. This page first breaks it three ways: a dead disk, a busy day, and a second team. "
        "Each break asks for one thing, and Kafka is those three things. Then the page shows what Kafka itself gets wrong.",
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "scenes": {
            "file": {"kind": "file", "lanes": 1, "shared": False, "sender": "add to file", "transport": "a file: events.log", "processor": "script 2: one reader", "store": "SQLite", "reader_lines": ["1 count", "2 save place"]},
            "file2": {"kind": "file", "lanes": 2, "shared": True, "sender": "add to file", "transport": "a file: events.log", "processor": "script 2, twice: one file", "store": "SQLite", "reader_lines": ["1 count", "2 save place"]},
            "kafka": {"kind": "kafka", "shared": False, "lanes": 3, "sender": "send, key = wallet", "transport": "Kafka: 1 topic, 3 partitions, 2 brokers", "processor": "script 2, three times: one group", "store": "Postgres", "reader_lines": ["1 count", "2 commit, every 50"]},
        },
        "categories": categories,
        "merchants": [""] + [MERCHANTS[m][0] for m in names],
        # One row per message, in the order it was sent:
        # id, kind, cents, category, merchant, sent (ms after 11:30), happened (ms after 11:30), partition.
        "events": [
            [
                t.transaction_id, t.kind[0], t.amount_cents, categories.index(t.merchant_category),
                names.index(t.merchant_id) + 1 if t.merchant_id else 0, ms(t.sent_time), ms(t.happened_at),
                partition_of[t.transaction_id],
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
        cwd=MILESTONE_DIR, capture_output=True, text=True,
    ).stdout  # fmt: skip
    found = re.search(r"(\d+) tests? collected", listed)
    return int(found.group(1)) if found else 0


def build_recap(tests: int | None = None) -> dict:
    f = facts()
    quiet, no_key, key, stop, crash, join, broken = (f[k]["run"] for k in ("quiet", "no_key", "key", "stop", "crash", "join", "broken"))
    resent = stream.resent()
    because_of_order = [w for w in key.below_zero if w != resent.wallet_id]
    runs = [
        {"what": "The wallet is the key", "drill": "A quiet day", "counted": quiet.counted, **counts(quiet.result), "below": len(quiet.below_zero)},
        {"what": "No key", "drill": "One reader of three is stopped for ten seconds", "counted": no_key.counted, **counts(no_key.result), "below": len(no_key.below_zero), "bad": True},
        {"what": "The wallet is the key", "drill": "One reader of three is stopped for ten seconds", "counted": key.counted, **counts(key.result), "below": len(key.below_zero), "good": True},
        {"what": "The wallet is the key", "drill": "All three readers are stopped for ten seconds", "counted": stop.counted, **counts(stop.result), "below": len(stop.below_zero), "good": True},
        {"what": "Commit every 50", "drill": "A reader crashes three times", "counted": crash.counted, **counts(crash.result), "below": len(crash.below_zero), "bad": True},
        {"what": "A real consumer group", "drill": "A second reader joins", "counted": join.counted, **counts(join.result), "below": None, "bad": True},  # a real group reads its partitions in another order on every run
        # This run both loses and doubles in the same wallets, so the exact counts of the run are shown, not the compare script's.
        {"what": "The wallet is the key", "drill": "One message is cut off", "counted": broken.counted, "lost": broken.never_counted, "doubled": broken.counted_again + 1, "wrong_minute": 5, "below": len(broken.below_zero), "bad": True},
    ]
    sizes = [sum(1 for p in quiet.partition_of.values() if p == n) for n in range(3)]
    notebooks = len(list((MILESTONE_DIR / "notebooks").glob("0*.ipynb")))
    return {
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "why": why(),
        "order": {
            "wallet": "W090",
            "top_up": money(by_id("W090-0003").amount_cents),
            "payment": money(by_id("W090-0004").amount_cents),
            "lowest_no_key": money(no_key.below_zero["W090"]),
            "below_no_key": len(no_key.below_zero),
            "below_key": len(because_of_order),
            "partitions_no_key": [no_key.partition_of["W090-0003"], no_key.partition_of["W090-0004"]],
            "partition_key": key.partition_of["W090-0003"],
        },
        "resend": {"id": resent.transaction_id, "amount": money(resent.amount_cents), "lowest": money(quiet.below_zero[resent.wallet_id]), "wallet": resent.wallet_id},
        "crash": {"doubled": crash.result["doubled"] - 1, "crashes": crash.crashes, "commit_every": COMMIT_EVERY, "each": [c["read_again"] for c in f["crash"]["crashes"]], "in_milestone_1": 3},
        "join": {"doubled": join.result["doubled"] - 1, "moved": join.moved},
        "broken": {"lost": broken.never_counted, "doubled": broken.counted_again, "partition": broken.gave_up_on[0], "characters": planted.BROKEN_KEEPS_CHARACTERS, "compare_says": [broken.result["lost"], broken.result["doubled"]]},
        "partitions": sizes,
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
            "drills": 9,
            "planted_cases_seen": 5,
            "planted_cases_fixed": 1,
            "words": len(WORDS),
            "sent": quiet.sent,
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
    print(f"Wrote {PAGE.name}: {len(flow['events'])} events, {len(flow['chapters'])} chapters.")
    print(f"Wrote {RECAP_PAGE.name}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
