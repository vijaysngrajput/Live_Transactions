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


@lru_cache(maxsize=1)
def facts() -> dict:
    """Every run of this milestone, played once. Both pages take their numbers from here."""
    return {
        "quiet": watched(True, plan.NO_DRILL),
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


def step(caption: str, tapes: list[dict], readers: list[str], shows: dict, dots: list | None = None) -> dict:
    return {"caption": caption, "tapes": tapes, "readers": readers, "shows": shows, "dots": dots or []}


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
            f"The reader of partition {partition} counts every message as it comes. It commits its offset to Kafka only after every {COMMIT_EVERY} messages, "
            f"because a commit is a call over the network. Its last commit was at offset {crash['committed']}.",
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


def chapters() -> list[dict]:
    f = facts()
    quiet = {"from": ms(planted.at(12, 2)), "to": ms(planted.at(12, 13)), "speed": 6, "loop": True}
    return [
        {
            "id": "was", "tone": "fault", "scene": "file", "mode": "run", **quiet, "kicker": "Still wrong",
            "title": "One file, one disk, one reader",
            "text": "This is where milestone 1 ended. Marigold Pay's money moves from the phones to the dashboard through two scripts and one file. "
            "It works on a quiet day. Now look at what the whole company stands on.",
            "points": [
                "The file is the only copy of the day's payments. If the disk dies, they die.",
                "There is one reader. A second one would count every line again, so it cannot be made faster.",
                "The risk team wants the same payments. They cannot read this file without a copy of their own.",
            ],
            "words": [],
        },
        {
            "id": "kafka", "tone": "fix", "scene": "kafka", "mode": "run", **quiet, "kicker": "The fix",
            "title": "Kafka: the same log, copied, split and shared",
            "text": "Kafka is the file of milestone 1, run as a service. The log is called a topic. It is split into three partitions, and each one is kept on two brokers. "
            "Three readers form one group, and Kafka gives each of them one partition.",
            "points": [
                f"The same {f['quiet']['run'].sent - 1:,} transactions. Lost 0. Three readers share the work.",
                "Each partition is a log of its own: only added to, and read from a remembered place.",
                "The place is now called an offset, and Kafka keeps it for the group.",
            ],
            "words": ["Broker", "Topic", "Partition", "Consumer group", "Replication"],
        },
        {
            "id": "no_key", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "Fault 1", "sender": "send, no key",
            "title": "With no key, a payment is counted before its top-up",
            "text": "Three partitions are read by three readers, each at its own speed. So nobody can say which of two messages in two partitions is counted first. "
            "Follow one customer through it, in five slow steps.",
            "points": [], "words": [], "steps": order_steps(False),
        },
        {
            "id": "key", "tone": "fix", "scene": "kafka", "mode": "closeup", "kicker": "The fix",
            "title": "The wallet is the key",
            "text": "The business needs one order only: the order of one wallet. So the sender gives every message its wallet as a key. Follow the same customer again.",
            "points": [], "words": ["Key"], "steps": order_steps(True),
        },
        {
            "id": "crash", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "Fault 2",
            "title": "A crash now reads up to fifty again",
            "text": "The reader still does two things: it counts, and it tells Kafka how far it is. Telling Kafka is called a commit. It is done once for every 50 messages. "
            "So the two lines of milestone 1 are now 50 messages apart.",
            "points": [], "words": ["Commit", "Lag"], "steps": crash_steps(),
        },
        {
            "id": "broken", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "Fault 3",
            "title": "One broken message stops a partition for ever",
            "text": "A partition is read in order, one message after the other. That is what keeps a wallet right. It also means: a message that cannot be read stands in the way of everything behind it.",
            "points": [], "words": [], "steps": broken_steps(),
        },
    ]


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
        "lede": "Milestone 1 left a wallet app's whole day in one file, read by one script. This page plays the same lunchtime through Kafka: "
        "three partitions, three readers. Then it shows what the key is for, and what a crash and a broken message still cost.",
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "scenes": {
            "file": {"lanes": 1, "sender": "add to file", "transport": "a file: events.log", "processor": "script 2: one reader", "store": "SQLite", "reader_lines": ["1 count", "2 save place"]},
            "kafka": {"lanes": 3, "sender": "send, key = wallet", "transport": "Kafka: 1 topic, 3 partitions, 2 brokers", "processor": "script 2, three times: one group", "store": "Postgres", "reader_lines": ["1 count", "2 commit, every 50"]},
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
