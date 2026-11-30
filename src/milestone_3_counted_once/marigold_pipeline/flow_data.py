"""Build the numbers shown on milestone_3_flow.html and milestone_3_recap.html.

The pages must never show a number typed by hand. This script plays the fixed stream through
Kafka and this milestone's real readers, with each drill, in a space of its own, and reads the
drills on real time from the scorecard. It puts what happened into the pages.

    uv run python -m marigold_pipeline.flow_data          write the pages' data
    uv run python -m marigold_pipeline.flow_data --check  fail if a page is out of date

It needs Kafka and Postgres: docker compose --profile m2 up -d. It takes about two minutes.
It never touches the space `m3`, your own run.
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
from generator.generate import messages
from marigold_pipeline.config import COMMIT_EVERY, MILESTONE_DIR, PROJECT_DIR
from marigold_pipeline.pipeline import play

PAGE = MILESTONE_DIR / "milestone_3_flow.html"
RECAP_PAGE = MILESTONE_DIR / "milestone_3_recap.html"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)
SPACE = "m3_pages"

QUESTION = "How much money moved in the last minute, how old is that number, and can I trust it?"
WAS_WRONG = "After any restart some transactions are counted twice. And one broken message stops its partition for ever."
STILL_WRONG = "The app team adds a field and renames another. Our reader breaks, or worse, reads empty values and carries on."
NEXT = "milestone 4, the message changes shape. A schema, a registry that holds every version of it, and rules for which changes are safe."

# The words this milestone teaches. The meanings are the same as in GLOSSARY.md.
WORDS = {
    "Delivery guarantee": "What a crash costs: at most once loses, at least once counts again, exactly once does neither.",
    "Idempotent consumer": "A reader for which the same message twice changes nothing.",
    "Dedup key": "The field that says two messages are the same transaction. Here: transaction_id.",
    "Retry with backoff": "Try again after a wait that grows each time, up to a cap, and give up after a limit.",
    "Poison message": "A message that fails the same way every time. Trying again cannot help.",
    "Dead-letter queue": "A second topic where a message that can never be counted is set aside, with its reason.",
    "Replay": "Sending a fixed message back to the main topic, to be counted like any other.",
    "Idempotent producer": "A sender whose own retries the broker keeps once, by a sender id and a number per message.",
    "Kafka transaction": "Messages written and offsets committed together, or not at all. It covers Kafka only.",
    "Exactly once": "An effect, not a delivery: a message may arrive again, and changes the store once.",
}

STRIPS = ["Schema registry", "State and checkpoints", "Monitoring"]
BEFORE = {"phones": "sender, key = the wallet", "transport": "Kafka: 1 topic, 3 partitions, 2 brokers", "processor": "three readers: count, then commit", "store": "Postgres: two tables", "dashboard": "Grafana"}
AFTER = {"phones": "the idempotent producer", "transport": "Kafka, and a dead-letter queue", "processor": "three readers: check, retry, count once", "store": "Postgres: two tables, and the ids counted", "dashboard": "Grafana"}

LEARNED = [
    ["Exactly once is an effect, not a delivery.", "Kafka still delivers a message again after a crash or a rebalance. The reader counts it once, because the id decides."],
    ["Two writes to two systems can never be made safe by their order.", "Count, then commit: a crash counts again. Commit, then count: a crash loses. One write in one transaction, the count with its id, is the way out."],
    ["Retry only what can pass, and only when a repeat is harmless.", "A store that blinks is worth waiting for, with a growing wait and a limit. A broken message is not: the same bytes fail the same way."],
    ["A dead-letter queue turns a stopped partition into one missing message.", "And a person must read it. Putting a message back is safe for the same reason retrying is."],
    ["Each kind of 'once' covers one place.", "The idempotent producer covers the sender's retries. A Kafka transaction covers a job that writes Kafka. Our Postgres needs the id check."],
]

QUIZ = [
    {
        "question": "After a reader crashes, the dashboard is right. But the logs say the reader read 33 messages again. Is something wrong?",
        "answer": "No. That is how it should work. The reader commits every 50 messages, so after a crash it reads again everything since its last commit. Each of those messages finds its transaction id already in the store, so nothing is added. Delivery is at least once. The effect on the store is exactly once.",
    },
    {
        "question": "Postgres is down for twenty seconds. A teammate wants the readers to retry every 10 milliseconds, for ever. What do you say?",
        "answer": "Wait longer each time, with a little chance in the wait, and stop after a limit. Retrying every 10 milliseconds hits a store that is starting up with every reader at once. Retrying for ever means a dead store is never reported. Here the wait starts at 0.2 seconds, doubles up to 5, and the reader gives up after a minute and says why. And retrying is only safe because a write that half happened was rolled back with its id.",
    },
    {
        "question": "The dead-letter queue has one message in it, a payment cut off in the middle. What happens to it, and to the payments after it?",
        "answer": "The payments after it were counted: the reader set the broken one aside and moved on, so it cost one payment, not a partition. A person reads the dead-letter queue, finds the bug, and sends the full payment again to the main topic. It is counted once, even if it is sent twice by mistake, because its id decides.",
    },
]


def ms(moment) -> int:
    """A moment as milliseconds since 11:30:00, the start of the stream."""
    return round((moment - STREAM_START).total_seconds() * 1000)


def by_id(transaction_id: str):
    return next(t for t in messages() if t.transaction_id == transaction_id)


def counts(result: dict) -> dict:
    return {"lost": result["lost"], "doubled": result["doubled"], "wrong_minute": result["wrong_minute"]}


def down_seconds(row: dict) -> str:
    """How long a container was stopped in a drill on real time, as its scorecard row's note says."""
    found = re.search(r"down for ([\d.]+) seconds", row["note"])
    return found.group(1) if found else "a few"


def measured(milestone: int, name: str) -> dict:
    """One row of the scorecard, as it was measured. A page never measures again: it reads the file."""
    rows = json.loads(SCORECARD.read_text())["rows"]
    return next(r for r in rows if r["milestone"] == milestone and r["name"] == name)


def watched(drill, guarantee: str = "exactly-once", replay_fixed: bool = False, keyed: bool = True) -> dict:
    """Play the whole stream once. Keep, for every crash, how much the reader had dealt with and not committed."""
    committed: dict[int, int] = {}
    last: dict[int, int] = {}
    crashes: list[dict] = []
    aside: list[dict] = []

    def watch(what: str, **d) -> None:
        if what in ("counted", "seen again"):
            last[d["partition"]] = d["offset"] + 1
        elif what == "committed":
            committed.update(d["offsets"])
        elif what == "set aside":
            aside.append({"partition": d["partition"], "offset": d["offset"], "reason": d["reason"]})
        elif what == "crashed":
            partition = int(d["reader"].split("-")[1]) - 1
            crashes.append({"on": d["why"], "partition": partition, "counted_up_to": last.get(partition, 0),
                            "committed": committed.get(partition, 0), "read_again": last.get(partition, 0) - committed.get(partition, 0)})  # fmt: skip

    run = play(keyed, drill, where=SPACE, watch=watch, guarantee=guarantee, replay_fixed=replay_fixed)
    return {"run": run, "crashes": crashes, "aside": aside}


@lru_cache(maxsize=1)
def facts() -> dict:
    """Every run of this milestone, played once. Both pages take their numbers from here."""
    return {
        "quiet_before": watched(plan.NO_DRILL, "at-least-once"),
        "crash_before": watched(plan.crash_the_reader(), "at-least-once"),
        "crash_lost": watched(plan.crash_the_reader(), "at-most-once"),
        "quiet": watched(plan.NO_DRILL),
        "crash": watched(plan.crash_the_reader()),
        "join": watched(plan.a_reader_joins()),
        "broken": watched(plan.a_broken_message()),
        "replayed": watched(plan.a_broken_message(), replay_fixed=True),
    }


# ---- A close-up is a short strip of one partition: eight cells, a marker, and some labels ----

CELLS = 8


def tape(tones: dict[int, str] | None = None, head: int = CELLS, labels: dict[int, str] | None = None) -> dict:
    cells = [""] * CELLS
    for slot, tone in (tones or {}).items():
        cells[slot] = tone
    return {"cells": cells, "head": head, "labels": [{"slot": s, "text": t} for s, t in (labels or {}).items()]}


def step(caption: str, tapes: list[dict], readers: list[str], shows: dict, dots: list | None = None, **more) -> dict:
    """One step of a close-up. `more` may hold: names, note, note_tone, store_gone."""
    return {"caption": caption, "tapes": tapes, "readers": readers, "shows": shows, "dots": dots or [], **more}


def shows(title: str, value: str, sub: str, tone: str = "") -> dict:
    return {"title": title, "value": value, "sub": sub, "tone": tone}


def one_lane(partition: int):
    def states(state: str) -> list[str]:
        return [state if p == partition else "running" for p in range(3)]

    def tapes(tones, head, labels=None):
        return [tape(tones, head, labels) if p == partition else tape() for p in range(3)]

    return states, tapes


# ---- The four problems of milestone 2, on milestone 2's pipeline ----


def restart_steps() -> list[dict]:
    """Milestone 2's reader crashes between counting and committing, and counts again."""
    seen = facts()["crash_before"]
    crash = max(seen["crashes"], key=lambda c: c["read_again"])
    total = sum(c["read_again"] for c in seen["crashes"])
    on_card = measured(2, "crash_reader")["doubled"]  # the scorecard's run of the same drill; where a crash lands differs per run
    scored = "" if on_card == total else f" (the scorecard's run of the same drill: {on_card})"
    victim, partition, again = by_id(crash["on"]), crash["partition"], crash["read_again"]
    states, tapes = one_lane(partition)
    did = {"top_up": "adds", "payment": "pays", "refund": "gets back"}[victim.kind]
    label = f"{victim.wallet_id} {did} {money(victim.amount_cents)}"
    done, since = {s: "good" for s in range(3)}, range(3, 8)
    mark = {2: f"committed: {crash['committed']}"}
    return [
        step(f"Milestone 2's reader of partition {partition} counts each message as it arrives, and tells Kafka how far it has got once every {COMMIT_EVERY}. "
             f"Since its last commit, at offset {crash['committed']}, it has counted {again} messages.",
             tapes({**done, **{s: "focus" for s in since}}, 3, {**mark, 7: label}), states("running"),
             shows("Counted, not committed", str(again), "messages in this partition")),
        step(f"It crashes on the last of them: {label}. A crash does not get to commit.",
             tapes({**done, **{s: "focus" for s in since}}, 3, {**mark, 7: label}), states("crashed"),
             shows("Counted, not committed", str(again), "and now the reader is gone", "bad")),
        step(f"It is started again, and asks Kafka where it was. Offset {crash['committed']}. It reads all {again} messages again, and the store adds every one a second time: "
             "it has no way to know that it has counted them already.",
             tapes({**done, **{s: "bad" for s in since}}, 8, {7: f"{again} counted twice"}), states("running"),
             shows("Counted twice", str(again), "in this one crash", "bad"), [{"lane": partition, "bad": True}]),
        step(f"Three crashes in this run: {total} transactions counted twice{scored}. A rebalance does the same. What is missing: "
             "a way for the store to know that a transaction was counted already.",
             tapes({**done, **{s: "bad" for s in since}}, 8, {7: f"{again} counted twice"}), states("running"),
             shows("Counted twice in the drill", str(total), "in three crashes", "bad"),
             note="we need: the store must know what it has counted", note_tone="bad"),
    ]


def twice_steps() -> list[dict]:
    """The app sends one payment twice, with the same id. Milestone 2's reader counts both."""
    run = facts()["quiet_before"]["run"]
    resent = stream.resent()
    partition = run.partition_of[resent.transaction_id]
    states, tapes = one_lane(partition)
    first, again = {5: "focus"}, {5: "focus", 7: "focus"}
    labels = {5: f"{resent.transaction_id} {money(resent.amount_cents)}", 7: "the same id, again"}
    return [
        step(f"At 12:25:00 the customer of wallet {resent.wallet_id} pays {money(resent.amount_cents)}. The app sends the payment, and waits for an answer.",
             tapes(first, 6, {5: labels[5]}), states("running"), shows(f"Payments of {resent.transaction_id} counted", "1", "the right number")),
        step(f"The answer does not come in time. So, {planted.RESEND_DELAY_SECONDS} seconds later, the app sends the same payment again, with the same id. "
             "Kafka cannot tell: it is a new message, at a new offset, behind the first one.",
             tapes(again, 8, labels), states("running"), shows("Messages for one payment", "2", "the same transaction_id")),
        step(f"Milestone 2's reader counts both. The dashboard shows two payments, and wallet {resent.wallet_id} is {money(resent.amount_cents)} short. "
             "Nobody crashed. What is missing: the transaction_id must decide, not the message.",
             tapes({5: "good", 7: "bad"}, 8, labels), states("running"), shows(f"Payments of {resent.transaction_id} counted", "2", f"{resent.wallet_id} is {money(resent.amount_cents)} short", "bad"),
             note="we need: the same id counts once", note_tone="bad"),
    ]


def store_steps() -> list[dict]:
    """The store is down for a few seconds. Milestone 2's readers crash, are restarted by hand, and count again."""
    row = measured(2, "stop_store")
    hands = re.search(r"by hand (\d+) times", row["note"])
    down = down_seconds(row)
    tones = {s: "good" for s in range(4)}
    return [
        step("The readers count, and Postgres stops: a restart, a network blip, a full disk. "
             "The readers cannot write. Milestone 2's reader has no answer to that, so it crashes.",
             [tape({**tones, 4: "wait"}, 4) for _ in range(3)], ["crashed"] * 3,
             shows("Readers running", "0", f"the store was down for {down} seconds", "bad"), store_gone=True, note="the store does not answer", note_tone="bad"),
        step("The person on call starts the readers again by hand" + (f", {hands.group(1)} times," if hands else "") + " once the store is back. "
             "Each start reads again from its last commit, and counts again what it had counted before the crash.",
             [tape({s: "bad" for s in range(1, 4)} | {4: "good", 5: "good"}, 6) for _ in range(3)], ["running"] * 3,
             shows("Counted twice", str(row["doubled"]), "measured in milestone 2's drill", "bad")),
        step("What is missing: a reader that waits, and tries again, until the store is back. "
             "And a count that a second try cannot double, because a try may have half happened.",
             [tape({s: "bad" for s in range(1, 4)} | {4: "good", 5: "good"}, 6) for _ in range(3)], ["running"] * 3,
             shows("Counted twice", str(row["doubled"]), "and a person woken up", "bad"), note="we need: wait, try again, and a count that is safe to repeat", note_tone="bad"),
    ]


def broken_problem_steps() -> list[dict]:
    """One message is cut off. Milestone 2's reader of that partition can never get past it."""
    row = measured(2, "broken_message")
    partition = facts()["broken"]["aside"][0]["partition"]
    states, tapes = one_lane(partition)
    behind = {s: "wait" for s in range(5, 8)}
    return [
        step(f"At 12:27:07 a phone sends a payment, and the message is cut off: {planted.BROKEN_KEEPS_CHARACTERS} characters of JSON with no end. It lands in partition {partition}.",
             tapes({4: "bad"}, 4, {4: "not valid JSON"}), states("running"), shows("Never counted, in this partition", "0", "so far")),
        step(f"Milestone 2's reader cannot read it, so it crashes. Started again, it reads from its last commit, counts those messages again, and crashes on the same message. "
             f"Every restart counts again: {row['doubled']} in all.",
             tapes({**{s: "bad" for s in range(1, 4)}, 4: "bad"}, 1, {4: "not valid JSON"}), states("crashed"),
             shows("Counted again, by restarting", str(row["doubled"]), "and the reader is still down", "bad")),
        step(f"Everything behind it in partition {partition} waits for ever: {row['lost']} transactions by the end of the day. What is missing: "
             "a place to put a message that can never be counted, so the rest can go on.",
             tapes({**{s: "bad" for s in range(1, 4)}, 4: "bad", **behind}, 4, {4: "not valid JSON", 7: "waiting, for ever"}),
             ["stopped" if p == partition else "running" for p in range(3)],
             shows("Never counted", str(row["lost"]), "transactions, by 13:00", "bad"), note="we need: set it aside, and go on", note_tone="bad"),
    ]


# ---- The fix, measured on milestone 3 ----


def proof_steps() -> list[dict]:
    f = facts()
    crash, replayed, quiet = f["crash"]["run"], f["replayed"]["run"], f["quiet"]["run"]
    store = measured(3, "stop_store")
    full = [tape({s: "good" for s in range(CELLS)}) for _ in range(3)]
    running = ["running"] * 3
    resent = stream.resent()
    return [
        step(f"Problem 1, the restart. The same three crashes. The readers read again {crash.seen_again} messages, as before. "
             f"Each one finds its id already in the store, and adds nothing. Counted twice: {crash.result['doubled']}.",
             full, running, shows("Counted twice, three crashes", str(crash.result["doubled"]), f"{crash.seen_again} met again, not counted", "good"),
             note="count and id in one store transaction", note_tone="good", ids=True, flash={"lane": 1, "text": f"{crash.seen_again} seen again: not counted"}),
        step(f"Problem 2, the payment sent twice. Both messages of {resent.transaction_id} arrive. The second finds the id counted, and changes nothing. "
             f"Wallet {resent.wallet_id} equals the answer key.",
             full, running, shows("Counted twice on a quiet day", str(quiet.result["doubled"]), f"{quiet.seen_again} message met again, not counted", "good"),
             note="the id decides", note_tone="good", ids=True, flash={"lane": quiet.partition_of.get(resent.transaction_id, 1), "text": f"{resent.transaction_id} again: not counted"}),
        step(f"Problem 3, the store. Postgres was stopped for {down_seconds(store)} seconds while three real readers counted the whole day. "
             "They waited, tried again with a growing wait, and went on. Nobody restarted them.",
             full, running, shows("Lost, and counted twice", f"{store['lost']} and {store['doubled']}", "with the store down, on real time", "good"),
             note="wait, try again, wait longer", note_tone="good", flash={"lane": 0, "text": "store down: wait, try again", "tone": "wait"}),
        step(f"Problem 4, the broken message. It went to the dead-letter queue with its reason, and the partition went on. "
             f"A person sent the fixed payment again, and it was counted once. Never counted: {replayed.never_counted}.",
             full, running, shows("Never counted", str(replayed.never_counted), f"{replayed.set_aside} set aside, fixed, counted once", "good"),
             note="set aside, fixed, sent again", note_tone="good",
             dlq={"count": str(replayed.set_aside), "label": "set aside: not valid JSON", "lit": True, "dot": True, "lane": f["broken"]["aside"][0]["partition"]}),
    ]


def price_steps() -> list[dict]:
    f = facts()
    lost, before, now = f["crash_lost"]["run"], f["crash_before"]["run"], f["crash"]["run"]
    one, one_before = measured(3, "backlog_one"), measured(3, "backlog_one_before")
    full = [tape({s: "good" for s in range(CELLS)}) for _ in range(3)]
    running = ["running"] * 3
    return [
        step(f"The same crash drill, three ways. Commit, then count: {lost.result['lost']} lost. Count, then commit: {before.result['doubled']} counted twice. "
             f"Count with the id: {now.result['lost']} lost, {now.result['doubled']} counted twice. Those are the three delivery guarantees, measured.",
             full, running, shows("Exactly once: lost, twice", f"{now.result['lost']} and {now.result['doubled']}", f"at most once lost {lost.result['lost']}, at least once doubled {before.result['doubled']}", "good")),
        step(f"The price is speed. With 30,000 messages waiting, one reader that checks the id counts {one['value']:,} a second. "
             f"The same reader without the check counts {one_before['value']:,}: each transaction is one more insert.",
             full, running, shows("One reader, counting once", f"{one['value']:,} a second", f"{one_before['value']:,} without the id check", "bad")),
        step("And a person. The dead-letter queue must be read, the bug found, and the fixed message sent again. A queue nobody reads is where money goes to be forgotten. "
             "Milestone 7 puts an alert on it.",
             full, running, shows("In the dead-letter queue", str(f["broken"]["run"].set_aside), "until somebody reads it", "bad"), note="a dead-letter queue must be read", note_tone="bad",
             dlq={"count": str(f["broken"]["run"].set_aside), "label": "waiting for a person", "lit": True}),
    ]


def chapters() -> list[dict]:
    quiet = {"from": ms(planted.at(12, 2)), "to": ms(planted.at(12, 13)), "speed": 6, "loop": True}
    m2 = {"crash": measured(2, "crash_reader")["doubled"], "join": measured(2, "reader_joins")["doubled"], "broken": measured(2, "broken_message")["lost"], "store": measured(2, "stop_store")["doubled"]}
    return [
        {
            "id": "was", "tone": "story", "scene": "kafka", "mode": "run", **quiet, "kicker": "Where we are",
            "title": "Milestone 2 works, on a quiet day",
            "text": "This is where milestone 2 ended. Marigold Pay's money moves from the phones through Kafka to three readers and Postgres. "
            "On a quiet day it is right. The next four parts break it in the four ways a normal day breaks it.",
            "points": ["A reader restarts.", "The app sends a payment twice.", "The store goes down for a few seconds.", "One message arrives broken."],
            "words": [],
        },
        {
            "id": "restart", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "Problem 1",
            "title": "A reader restarts, and counts again",
            "text": "Milestone 2's reader counts, and now and then tells Kafka how far it has got. A crash between the two counts everything since then again.",
            "issue": f"After a crash or a rebalance the reader reads again everything since its last commit, and adds it again: {m2['crash']} counted twice in three crashes, {m2['join']} when a reader joins.",
            "fix": "Count each transaction together with its id, in one store transaction. A message seen again finds its id, and changes nothing: part 7, step 1.",
            "points": [], "words": ["Delivery guarantee"], "steps": restart_steps(),
        },
        {
            "id": "twice", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "Problem 2",
            "title": "The app sends one payment twice",
            "text": "Nothing crashes here. The app sends the same payment twice, with the same id, because it did not get an answer in time.",
            "issue": f"Kafka gets two messages, and the reader counts both. Wallet {stream.resent().wallet_id} is {money(stream.resent().amount_cents)} short.",
            "fix": "Let the transaction_id decide, not the message. The second one finds the id counted: part 7, step 2.",
            "points": [], "words": ["Dedup key"], "steps": twice_steps(),
        },
        {
            "id": "store", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "Problem 3",
            "title": "The store goes down for a few seconds",
            "text": "Postgres blinks: a restart, a network drop. Milestone 2's reader cannot write, so it crashes, and somebody must start it again.",
            "issue": f"The readers crash, are restarted by hand, and each restart counts again from its last commit: {m2['store']} counted twice.",
            "fix": "Wait, try again with a growing wait, and give up after a minute with a reason. Safe because a repeat changes nothing: part 7, step 3.",
            "points": [], "words": ["Retry with backoff"], "steps": store_steps(),
        },
        {
            "id": "broken", "tone": "fault", "scene": "kafka", "mode": "closeup", "kicker": "Problem 4",
            "title": "One broken message stops a partition for ever",
            "text": "A partition is read in order. A message that can never be read stands in front of everything behind it.",
            "issue": f"The reader crashes on it at every restart, and {m2['broken']} transactions behind it are never counted. A third of the dashboard freezes.",
            "fix": "Set the message aside in a dead-letter queue, with its reason, and go on. A person fixes it and sends it again: part 7, step 4.",
            "points": [], "words": ["Poison message"], "steps": broken_problem_steps(),
        },
        {
            "id": "once", "tone": "fix", "scene": "once", "mode": "run", **quiet, "kicker": "So: count once",
            "title": "Check, retry, set aside, count once",
            "text": "The four problems ask for three things. A store that knows what it has counted. A reader that waits for the store. A place for what can never be counted. "
            "Watch the same lunchtime with all three.",
            "points": [
                "The store keeps every transaction_id it has counted. The id and the money are written in one transaction: an idempotent consumer.",
                "A store error is tried again, with a growing wait, for up to a minute.",
                "A message that can never be counted goes to the dead-letter queue, with its reason. A person can fix it and send it again.",
                "The sender is an idempotent producer: its own retries are kept once by Kafka.",
            ],
            "words": ["Idempotent consumer", "Dead-letter queue", "Replay", "Idempotent producer"],
        },
        {
            "id": "proof", "tone": "fix", "scene": "once", "mode": "closeup", "kicker": "The proof",
            "title": "The four problems, counted once",
            "text": "Each of the four problems, run again on this milestone's readers, and measured.",
            "points": [], "words": ["Exactly once"], "steps": proof_steps(),
        },
        {
            "id": "price", "tone": "fault", "scene": "once", "mode": "closeup", "kicker": "The price",
            "title": "What counting once costs",
            "text": "Nothing here is free: the guarantee, the speed, and a person who reads the dead-letter queue.",
            "issue": "Each transaction is one more insert, so a reader is slower. And the dead-letter queue must be read by a person.",
            "fix": "Not fixed: it is the price. Milestone 7 alerts when the dead-letter queue is not empty.",
            "points": [], "words": ["Kafka transaction"], "steps": price_steps(),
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
    """What milestone 3 changed: milestone 2 next to milestone 3, from the scorecard."""
    one = lambda name: measured(2, name)  # noqa: E731
    two = lambda name: measured(3, name)  # noqa: E731
    gap = two("middle")["value"] - one("middle")["value"]
    replayed = facts()["replayed"]["run"]
    return [
        {
            "ask": "On a normal day, is anything counted twice?",
            "before": f"{one('doubled')['value']} counted twice", "after": f"{two('doubled')['value']} counted twice",
            "verdict": _verdict(one("doubled")["value"], two("doubled")["value"]),
            "problem": "The app sends one payment twice, with the same id, and both were counted.",
            "fix": "The second one finds its id already counted, and changes nothing (part 3).",
        },
        {
            "ask": "A reader crashes 3 times. How many are counted twice?",
            "before": f"{one('crash_reader')['doubled']}", "after": f"{two('crash_reader')['doubled']}",
            "verdict": _verdict(one("crash_reader")["doubled"], two("crash_reader")["doubled"]),
            "problem": "Each restart counted again everything since its last commit.",
            "fix": f"The messages still come again ({two('crash_reader').get('seen_again', 'some')} of them). Each finds its id, and adds nothing (part 2).",
        },
        {
            "ask": "A reader joins the group. How many are counted twice?",
            "before": f"{one('reader_joins')['doubled']}", "after": f"{two('reader_joins')['doubled']}",
            "verdict": _verdict(one("reader_joins")["doubled"], two("reader_joins")["doubled"]),
            "problem": "The rebalance handed work in hand to the other reader, which counted it again.",
            "fix": "The same messages are read again, and counted once.",
        },
        {
            "ask": "The store goes down. Is anything lost or counted twice?",
            "before": f"lost {one('stop_store')['lost']}, twice {one('stop_store')['doubled']}", "after": f"lost {two('stop_store')['lost']}, twice {two('stop_store')['doubled']}",
            "verdict": _verdict(one("stop_store")["doubled"], two("stop_store")["doubled"]),
            "problem": "The readers crashed, were started again by hand, and counted again (part 4).",
            "fix": "The readers wait and try again, with a growing wait. Nobody restarts them.",
        },
        {
            "ask": "One message cannot be read. Is the rest counted?",
            "before": f"{one('broken_message')['lost']:,} never counted", "after": f"{replayed.never_counted} never counted",
            "verdict": _verdict(one("broken_message")["lost"], replayed.never_counted),
            "problem": "The reader stopped on it at every restart, and a third of the dashboard froze (part 5).",
            "fix": f"It is set aside in the dead-letter queue ({replayed.set_aside}), and the partition goes on. Fixed and sent again, it is counted once.",
        },
        {
            "ask": "How old is the number?",
            "before": f"half within {one('middle')['value']} s", "after": f"half within {two('middle')['value']} s",
            "verdict": {"word": "about the same", "tone": "same"} if abs(gap) <= ABOUT_THE_SAME_SECONDS else _verdict(one("middle")["value"], two("middle")["value"]),
            "problem": "From the tap on the phone to the store. Most of it is the phone itself.",
            "fix": f"The id check adds {gap:+.2f} s in the middle.",
        },
        {
            "ask": "30,000 messages wait. How fast does one reader count them?",
            "before": f"{one('backlog_one')['value']:,} a second", "after": f"{two('backlog_one')['value']:,} a second",
            "verdict": {"word": "worse: the price", "tone": "bad"} if two("backlog_one")["value"] < one("backlog_one")["value"] else _verdict(-one("backlog_one")["value"], -two("backlog_one")["value"]),
            "problem": "Milestone 2's reader adds each transaction, and nothing else.",
            "fix": f"Each transaction is one more insert: its id. On the same laptop, the same day, without the check: {two('backlog_one_before')['value']:,} a second.",
        },
        {
            "ask": "What does it use on this laptop?",
            "before": f"{one('memory')['value']:,} MB, {one('containers')['value']} containers", "after": f"{two('memory')['value']:,} MB, {two('containers')['value']} containers",
            "verdict": _verdict(one("containers")["value"], two("containers")["value"]),
            "problem": "Two brokers, Postgres, Grafana, and three readers.",
            "fix": "The same four containers. The dead-letter queue is one more topic, not one more container. Memory moves a little from run to run.",
        },
        {
            "ask": "What must the person on call check?",
            "before": f"{one('on_call')['value']} things", "after": f"{two('on_call')['value']} things",
            "verdict": _verdict(one("on_call")["value"], two("on_call")["value"]),
            "problem": "Every broker, both copies, every reader, the lag, the store, the disks.",
            "fix": "Also: how many messages are in the dead-letter queue, and why.",
        },
        {
            "ask": "How much code of our own?",
            "before": f"{one('lines')['value']} lines", "after": f"{two('lines')['value']} lines",
            "verdict": _verdict(one("lines")["value"], two("lines")["value"]),
            "problem": "A sender, a reader, a store.",
            "fix": "Checking each message, retrying the store, the dead-letter queue, and replay.",
        },
    ]


@lru_cache(maxsize=1)
def _built() -> str:
    f = facts()
    names = sorted(MERCHANTS)
    categories = ["", "cafe", "groceries", "pharmacy", "restaurant", "transport"]
    partition_of = f["quiet"]["run"].partition_of
    data = {
        "milestone": 3,
        "of": 7,
        "title": "Every transaction counted once",
        "lede": "Milestone 2 is right on a quiet day. This page first breaks it four ways that every normal day brings: a restart, a payment sent twice, a store that blinks, and a broken message. "
        "Each break asks for one thing. Then the page counts what the fix costs.",
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "scenes": {
            "kafka": {"kind": "kafka", "shared": False, "lanes": 3, "sender": "send, key = wallet", "transport": "Kafka: 1 topic, 3 partitions, 2 brokers", "processor": "count, then commit", "store": "Postgres", "reader_lines": ["1 count", "2 commit, every 50"]},
            "once": {"kind": "kafka", "shared": False, "lanes": 3, "sender": "send, idempotent", "transport": "Kafka + dead-letter queue", "processor": "count once", "store": "Postgres + ids", "reader_lines": ["1 check", "2 count, once", "3 commit, every 50"], "parts": ["dlq", "ids"], "dlq": "0"},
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
    listed = subprocess.run([sys.executable, "-m", "pytest", "--collect-only", "-q"], cwd=MILESTONE_DIR, capture_output=True, text=True).stdout
    found = re.search(r"(\d+) tests? collected", listed)
    return int(found.group(1)) if found else 0


def build_recap(tests: int | None = None) -> dict:
    f = facts()
    runs = [
        {"what": "Milestone 2's reader", "drill": "A quiet day", "run": f["quiet_before"]["run"], "bad": True},
        {"what": "Counting once", "drill": "A quiet day", "run": f["quiet"]["run"], "good": True},
        {"what": "Commit, then count", "drill": "A reader crashes three times", "run": f["crash_lost"]["run"], "bad": True},
        {"what": "Count, then commit", "drill": "A reader crashes three times", "run": f["crash_before"]["run"], "bad": True},
        {"what": "Counting once", "drill": "A reader crashes three times", "run": f["crash"]["run"], "good": True},
        {"what": "Counting once", "drill": "A second reader joins", "run": f["join"]["run"], "good": True},
        {"what": "Counting once", "drill": "One message is cut off", "run": f["broken"]["run"]},
        {"what": "Counting once, and the fix sent again", "drill": "One message is cut off", "run": f["replayed"]["run"], "good": True},
    ]
    table = [
        {"what": r["what"], "drill": r["drill"], "counted": r["run"].counted, "lost": r["run"].never_counted, "doubled": r["run"].counted_again,
         "again": r["run"].seen_again, "aside": r["run"].set_aside, "good": r.get("good", False), "bad": r.get("bad", False)}
        for r in runs
    ]  # fmt: skip
    store2, store3 = measured(2, "stop_store"), measured(3, "stop_store")
    notebooks = len(list((MILESTONE_DIR / "notebooks").glob("0*.ipynb")))
    resent = stream.resent()
    return {
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "problems": [
            {"title": "A reader restarts", "before": f"{measured(2, 'crash_reader')['doubled']} counted twice", "need": "The store must know what it has counted", "word": "Idempotent consumer, dedup key", "after": f"{f['crash']['run'].result['doubled']} counted twice"},
            {"title": "The app sends a payment twice", "before": f"{resent.wallet_id} {money(resent.amount_cents)} short", "need": "The id decides, not the message", "word": "Dedup key", "after": f"{f['quiet']['run'].result['doubled']} counted twice"},
            {"title": "The store goes down", "before": f"{store2['doubled']} counted twice, restarted by hand", "need": "Wait and try again, safely", "word": "Retry with backoff", "after": f"lost {store3['lost']}, counted twice {store3['doubled']}"},
            {"title": "One broken message", "before": f"{measured(2, 'broken_message')['lost']} never counted", "need": "Set it aside, and go on", "word": "Dead-letter queue, replay", "after": f"{f['replayed']['run'].never_counted} never counted"},
        ],
        "guarantees": [
            {"name": "At most once", "order": "Commit, then count", "lost": f["crash_lost"]["run"].result["lost"], "doubled": f["crash_lost"]["run"].result["doubled"]},
            {"name": "At least once", "order": "Count, then commit", "lost": f["crash_before"]["run"].result["lost"], "doubled": f["crash_before"]["run"].result["doubled"]},
            {"name": "Exactly once", "order": "Count with the id, in one transaction", "lost": f["crash"]["run"].result["lost"], "doubled": f["crash"]["run"].result["doubled"]},
        ],
        "seen_again": f["crash"]["run"].seen_again,
        "speed": {"once": measured(3, "backlog_one")["value"], "before": measured(3, "backlog_one_before")["value"]},
        "runs": table,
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
            "drills": 6,
            "planted_cases_fixed": 5,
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
