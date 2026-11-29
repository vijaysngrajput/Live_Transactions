"""Build the numbers shown on milestone_4_flow.html and milestone_4_recap.html.

The pages must never show a number typed by hand. This script plays the fixed stream, with the
app team's two releases, through this milestone's real readers. It also plays the same stream
through milestone 3's own code, in its own folder and its own process, to show what the releases
did before there was a schema. It reads the drills on real time from the scorecard.

    uv run python -m marigold_pipeline.flow_data          write the pages' data
    uv run python -m marigold_pipeline.flow_data --check  fail if a page is out of date

It needs Kafka, Postgres and the schema registry: docker compose --profile m4 up -d.
It never touches the space `m4`, your own run.
"""

import json
import re
import subprocess
import sys
from functools import lru_cache
from pathlib import Path

from drills import plan
from generator import planted
from generator.catalog import MERCHANTS, STREAM_START
from generator.generate import messages
from marigold_pipeline import schemas
from marigold_pipeline.config import MILESTONE_DIR, PROJECT_DIR
from marigold_pipeline.pipeline import play

PAGE = MILESTONE_DIR / "milestone_4_flow.html"
RECAP_PAGE = MILESTONE_DIR / "milestone_4_recap.html"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)
SPACE = "m4_pages"
MILESTONE_3 = PROJECT_DIR / "src" / "milestone_3_counted_once"

QUESTION = "How much money moved in the last minute, how old is that number, and can I trust it?"
WAS_WRONG = "The app team adds a field and renames another. Our reader breaks, or worse, reads empty values and carries on."
STILL_WRONG = "We add up by the minute a message arrives, so a phone that was offline puts its money in the wrong minute. And every check is one call to Postgres per transaction."
NEXT = "milestone 5, time, with PySpark Structured Streaming. Event time, windows, the watermark, and state that lives next to the key."

# The words this milestone teaches. The meanings are the same as in GLOSSARY.md.
WORDS = {
    "Schema": "The written shape of a message: its fields, their types, and a default for a field that may be missing.",
    "Serialisation format": "How a message is turned into bytes. JSON carries field names. Avro carries only values, and needs the schema to be read.",
    "Schema registry": "A service that keeps every version of a schema, and refuses a new version that breaks the rule.",
    "Schema evolution": "Changing the shape of a message over time, version by version, without breaking the readers.",
    "Compatibility": "The rule for a new version. Backward: it reads older messages. Forward: older readers read it. Full: both.",
    "Default value": "The value a reader uses for a field the message does not have. It makes a new field safe.",
    "Breaking change": "A change after which some reader cannot read some message: a field renamed, removed with no default, or given a new type.",
    "Data contract": "The written agreement between the team that writes a message and the teams that read it: the schema, and rules about what values mean.",
    "Release order": "Who ships first. Under backward compatibility, the readers, so they know a version before its first message arrives.",
}

STRIPS = ["State and checkpoints", "Monitoring"]
BEFORE = {"phones": "sender: JSON", "transport": "Kafka, and a dead-letter queue", "processor": "three readers: guess the shape", "store": "Postgres", "dashboard": "Grafana"}
AFTER = {"phones": "sender: Avro, a registered schema", "transport": "Kafka, and a dead-letter queue", "processor": "three readers: the schema by its id, the contract", "store": "Postgres", "dashboard": "Grafana"}

LEARNED = [
    ["The shape of a message is a promise between two teams.", "Write it down as a schema, keep every version in a registry, and let the registry refuse a version that breaks it."],
    ["A new field is safe if it has a default.", "Old messages lack it, and the default fills in. A rename is a remove and an add: without a default it breaks every reader of old messages."],
    ["Backward compatibility decides who releases first.", "A new version must read old messages, so the readers are released first. Forward is the other way round."],
    ["A schema checks shape, not meaning.", "\"1840\" and \"18.40\" are both valid text. The data contract's rules catch what the schema cannot, and send the message aside with the rule it broke."],
    ["Avro carries no field names.", "So a message is less than half the size of the same message in JSON, and cannot be read without its schema."],
]

QUIZ = [
    {
        "question": "The app team wants to add a field, `channel`, to every message. Is it safe, and what must they do?",
        "answer": "Safe, if it has a default value. Under backward compatibility a new version must read every message of the version before it, and older messages do not have `channel`: the default fills in. They register the new version first, and the registry checks it. The readers are released first, then the app.",
    },
    {
        "question": "The app team renames `amount` to `amount_cents`. What happened in milestone 3, and what should happen?",
        "answer": "Without a schema, the reader got messages with no `amount`, set every one aside, and the last third of the day never reached the dashboard. With a registry, the rename is a breaking change: the new version cannot read older messages, so the registry refuses it, and the release is stopped before a single message is sent in it.",
    },
    {
        "question": "From 12:35 every amount is 100 times too high, and every check is green. What could have caught it?",
        "answer": "Not the schema: \"1840\" is valid text, exactly as \"18.40\" is. The data contract can: it says an amount is dollars with exactly two places. The reader checks every message against it, and sets aside those that break it, with the rule. Once the app team fixes the cause, the messages are sent again and counted once.",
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


def watched_m4(**more) -> dict:
    return {"run": play(where=SPACE, **more)}


MILESTONE_3_RUN = """
import json
from marigold_pipeline.pipeline import play
out = {}
for name, extras in (("new_field", ("resend", "new_field")), ("renamed", ("resend", "new_field", "renamed")), ("cents", ("resend", "new_field", "cents"))):
    run = play(where="m4_pages_m3", extras=extras)
    out[name] = {"counted": run.counted, "set_aside": run.set_aside, "never_counted": run.never_counted, "lost": run.result["lost"],
                 "doubled": run.result["doubled"], "wrong_cells": run.result["money_per_minute"]["right_count_wrong_amount"],
                 "below_zero": len(run.below_zero)}
print(json.dumps(out))
"""


@lru_cache(maxsize=1)
def milestone_3() -> dict:
    """The app's releases played through milestone 3's own code, in its own folder: what they did before there was a schema."""
    done = subprocess.run([sys.executable, "-c", MILESTONE_3_RUN], cwd=MILESTONE_3, capture_output=True, text=True, timeout=900)
    if done.returncode:
        raise RuntimeError("milestone 3 could not be played: " + done.stderr[-600:])
    return json.loads(done.stdout.strip().splitlines()[-1])


@lru_cache(maxsize=1)
def facts() -> dict:
    """Every run of this milestone, played once. Both pages take their numbers from here."""
    return {
        "quiet": watched_m4(),
        "released": watched_m4(releases=True),
        "cents": watched_m4(releases=True, cents=True),
        "fixed": watched_m4(releases=True, cents=True, replay_fixed=True),
        "crash": watched_m4(drill=plan.crash_the_reader()),
        "broken": watched_m4(drill=plan.a_broken_message(), replay_fixed=True),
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


# ---- The app's releases, on milestone 3's pipeline ----


def lanes(tones: dict[int, str], head: int = CELLS, labels: dict[int, str] | None = None) -> list[dict]:
    return [tape(tones, head, labels if p == 1 else None) for p in range(3)]


RUNNING = ["running"] * 3
FIRST = {s: "good" for s in range(5)}


def new_field_steps() -> list[dict]:
    before = milestone_3()["new_field"]
    return [
        step("At 12:30 the app team releases a new version of the app. From then on every message has one more field, `channel`: where the customer tapped. "
             "Nobody told the data team.", lanes(FIRST | {5: "focus", 6: "focus", 7: "focus"}, 8, {7: "+ channel"}), RUNNING,
             shows("Messages with a field the reader never saw", "every one", "from 12:30")),
        step(f"Milestone 3's reader reads JSON. It takes the fields it knows, and skips `channel`. Lost: {before['lost']}. Counted twice: {before['doubled']}.",
             lanes({s: "good" for s in range(8)}, 8, {7: "+ channel"}), RUNNING, shows("Lost", str(before["lost"]), "nothing broke")),
        step("Nothing broke. But nobody decided that this change was safe, and nobody could have stopped one that was not. This time it was luck. "
             "What is missing: the shape of a message, written down, and a rule that says which change is allowed.",
             lanes({s: "good" for s in range(8)}, 8, {7: "+ channel"}), RUNNING, shows("Changes checked before release", "0", "it was luck", "bad"),
             note="we need: the shape written down, and a rule", note_tone="bad"),
    ]


def rename_steps() -> list[dict]:
    before = milestone_3()["renamed"]
    return [
        step("At 12:35 the app team releases again. They rename `amount` to `amount_cents`, and send whole cents: 1840 for $18.40. "
             "Every message after 12:35 has no `amount` at all.", lanes(FIRST | {5: "focus", 6: "focus", 7: "focus"}, 8, {7: "no amount"}), RUNNING,
             shows("Messages with no amount", "every one", "from 12:35", "bad")),
        step("Milestone 3's reader checks that a message has its fields. `amount` is missing, so it sets the message aside in the dead-letter queue. And the next. And the next.",
             lanes(FIRST | {5: "bad", 6: "bad", 7: "bad"}, 8, {7: "set aside"}), RUNNING,
             shows("Set aside", f"{before['set_aside']:,}", "every message after 12:35", "bad"),
             dlq={"count": f"{before['set_aside']:,}", "label": "set aside: missing field amount", "lit": True, "dot": True}),
        step(f"By 13:00 {before['never_counted']:,} transactions are in the dead-letter queue and not on the dashboard: the last third of the day. "
             "What is missing: a way to refuse such a change before the first message is sent.",
             lanes(FIRST | {5: "bad", 6: "bad", 7: "bad"}, 8, {7: "set aside"}), RUNNING,
             shows("Never counted", f"{before['never_counted']:,}", "a third of the day", "bad"), note="we need: refuse a breaking change before it ships", note_tone="bad",
             dlq={"count": f"{before['set_aside']:,}", "label": "set aside: missing field amount", "lit": True}),
    ]


def cents_steps() -> list[dict]:
    before = milestone_3()["cents"]
    return [
        step("Or the app team keeps the name `amount`, and puts cents in it. A payment of $18.40 now says \"1840\". Every message has every field. Every value is a number.",
             lanes(FIRST | {5: "focus", 6: "focus", 7: "focus"}, 8, {7: "1840"}), RUNNING,
             shows("Messages a reader can read", "every one", "and every one is wrong")),
        step(f"Milestone 3's reader counts them all, as dollars: $1,840.00 where $18.40 was paid. Lost: {before['lost']}. Counted twice: {before['doubled']}. Every check is green.",
             lanes(FIRST | {5: "bad", 6: "bad", 7: "bad"}, 8, {7: "×100"}), RUNNING,
             shows("Lost, and counted twice", f"{before['lost']} and {before['doubled']}", "every check green")),
        step(f"But {before['wrong_cells']} cells of the dashboard have the wrong amount, and {before['below_zero']} wallets went below zero. Nobody is told. "
             "What is missing: rules about what a value means, not only its type.",
             lanes(FIRST | {5: "bad", 6: "bad", 7: "bad"}, 8, {7: "×100"}), RUNNING,
             shows("Dashboard cells with the wrong amount", str(before["wrong_cells"]), f"{before['below_zero']} wallets below zero", "bad"),
             note="we need: rules about what a value means", note_tone="bad", flash={"lane": 1, "text": "every check green", "tone": "bad"}),
    ]


def proof_steps() -> list[dict]:
    f = facts()
    released, cents, fixed = f["released"]["run"], f["cents"]["run"], f["fixed"]["run"]
    good = lanes({s: "good" for s in range(8)})
    wrong = cents.result["money_per_minute"]["right_count_wrong_amount"]
    return [
        step("The new field, as version 2 of the schema, with a default: \"unknown\". The registry checks it: a version 2 reader can read every version 1 message. Accepted. "
             f"Lost: {released.result['lost']}.", good, RUNNING, shows("Version 2, the new field", "accepted", f"lost {released.result['lost']}", "good"),
             note="a new field with a default: safe", note_tone="good", registry={"versions": [[1, "ok"], [2, "ok"]], "lit": True, "dot": True}),
        step("The rename, as version 3. A version 3 reader could not read older messages: they have no `amount_cents`. The registry refuses it. "
             "The release is stopped, and the app goes on in version 2. No message was ever sent in version 3.",
             good, RUNNING, shows("Version 3, the rename", "refused", f"never counted {released.never_counted}", "good"), note="the registry refused version 3", note_tone="good",
             registry={"versions": [[1, "ok"], [2, "ok"], [3, "refused"]], "lit": True, "dot": True}),
        step(f"Cents in `amount`. The schema cannot see it: both are text. The data contract can: an amount is dollars with two places. The reader sets aside {cents.set_aside} messages, with the rule they broke. "
             f"Wrong amounts on the dashboard: {wrong}.",
             lanes(FIRST | {5: "wait", 6: "wait", 7: "wait"}, 8, {7: "set aside"}), RUNNING,
             shows("Dashboard cells with the wrong amount", str(wrong), f"{cents.set_aside} set aside, with the rule", "good"),
             note="the contract: amount is dollars with two places", note_tone="good",
             dlq={"count": f"{cents.set_aside:,}", "label": "set aside: the contract", "lit": True, "dot": True}),
        step(f"The app team fixes the cause. The set-aside messages are fixed, 1840 to 18.40, and sent again. Each is counted once. Lost: {fixed.result['lost']}. Counted twice: {fixed.result['doubled']}.",
             good, RUNNING, shows("Lost, and counted twice", f"{fixed.result['lost']} and {fixed.result['doubled']}", f"{fixed.replayed} fixed and sent again", "good"),
             note="fixed, sent again, counted once", note_tone="good",
             dlq={"count": f"{fixed.set_aside:,}", "label": "fixed and sent again", "lit": True}, flash={"lane": 1, "text": "sent again: counted once"}),
    ]


def price_steps() -> list[dict]:
    good = lanes({s: "good" for s in range(8)})
    size = measured(4, "message_bytes")
    one3, one4 = measured(3, "backlog_one"), measured(4, "backlog_one")
    return [
        step(f"One more container: the registry. Milestone 3 ran {measured(3, 'containers')['value']}, this milestone runs {measured(4, 'containers')['value']}. "
             f"Memory in all: {measured(4, 'memory')['value']:,} MB.", good, RUNNING,
             shows("Containers", str(measured(4, "containers")["value"]), f"{measured(4, 'memory')['value']:,} MB in all", "bad")),
        step(f"Avro carries no field names, so a message is smaller: {size['value']} bytes, where the same message in JSON is {size['json_bytes']}. "
             f"Decoding and the contract cost time: with 30,000 messages waiting one reader counts {one4['value']:,} a second, where milestone 3's counted {one3['value']:,}.",
             good, RUNNING, shows("One message", f"{size['value']} bytes", f"in JSON: {size['json_bytes']}", "good")),
        step("And a rule people must keep. The readers are released before the app, so they know a version before its first message arrives. "
             "The contract is a file two teams must read, and agree on. And no rule catches every wrong meaning.",
             good, RUNNING, shows("Release order", "readers first", "then the app", "bad"), note="a release needs an order", note_tone="bad",
             registry={"versions": [[1, "ok"], [2, "ok"]], "lit": True}),
    ]


def chapters() -> list[dict]:
    quiet = {"from": ms(planted.at(12, 2)), "to": ms(planted.at(12, 13)), "speed": 6, "loop": True}
    m3 = milestone_3()
    return [
        {
            "id": "was", "tone": "story", "scene": "m3", "mode": "run", **quiet, "kicker": "Where we are",
            "title": "Milestone 3 counts every transaction once",
            "text": "This is where milestone 3 ended. Every transaction is counted once, through restarts, retries and a store that goes down. "
            "But the readers trust that every message looks the way it did on the day they were written. The app team releases every week. The next three parts are its releases.",
            "points": ["12:30: the app adds a field.", "12:35: the app renames `amount`.", "Or, 12:35: the app keeps the name, and sends cents."],
            "words": [],
        },
        {
            "id": "field", "tone": "fault", "scene": "m3", "mode": "closeup", "kicker": "Release 1",
            "title": "The app adds a field",
            "text": "A small release: one more field in every message. Watch what milestone 3's reader does with it.",
            "issue": f"Nothing breaks: lost {m3['new_field']['lost']}. But nobody decided the change was safe, and nobody could have stopped one that was not.",
            "fix": "Write the shape down as a schema, with a default for the new field. The registry checks the new version before it ships: part 6, step 1.",
            "points": [], "words": ["Schema", "Default value"], "steps": new_field_steps(),
        },
        {
            "id": "rename", "tone": "fault", "scene": "m3", "mode": "closeup", "kicker": "Release 2",
            "title": "The app renames a field, and a third of the day disappears",
            "text": "A rename looks small to the team that makes it. To every reader it is a field that is gone.",
            "issue": f"Every message after 12:35 has no `amount`. Milestone 3's reader sets each one aside: {m3['renamed']['never_counted']:,} transactions never reach the dashboard.",
            "fix": "The registry refuses the new version, because it could not read older messages. The release is stopped before any message is sent: part 6, step 2.",
            "points": [], "words": ["Breaking change", "Schema registry"], "steps": rename_steps(),
        },
        {
            "id": "cents", "tone": "fault", "scene": "m3", "mode": "closeup", "kicker": "Release 2, another way",
            "title": "The app sends cents, and every check is green",
            "text": "The worst kind of fault: nothing fails. Every message is valid, and every amount is wrong.",
            "issue": f"\"1840\" is counted as $1,840.00. Lost {m3['cents']['lost']}, counted twice {m3['cents']['doubled']}, and {m3['cents']['wrong_cells']} dashboard cells are wrong. Nobody is told.",
            "fix": "A data contract: an amount is dollars with two places. A message that breaks it is set aside with the rule, fixed, and sent again: part 6, steps 3 and 4.",
            "points": [], "words": ["Data contract"], "steps": cents_steps(),
        },
        {
            "id": "schema", "tone": "fix", "scene": "m4", "mode": "run", **quiet, "kicker": "So: a schema",
            "title": "The shape written down, versioned, and checked",
            "text": "The three releases ask for three things. The shape of a message, written down. A rule for which change is allowed, checked before a release. And rules about what a value means. "
            "Watch the same lunchtime, written in Avro with a registered schema.",
            "points": [
                "Every message is written in Avro, and starts with the id of its schema. A reader fetches that version from the registry, once.",
                "The registry keeps every version, and refuses one that could not read older messages: backward compatibility.",
                "A new field needs a default. So the readers are released first, then the app.",
                "The data contract says what a value means. A message against it is set aside, with the rule it broke.",
            ],
            "words": ["Serialisation format", "Compatibility", "Schema evolution", "Release order"],
        },
        {
            "id": "proof", "tone": "fix", "scene": "m4", "mode": "closeup", "kicker": "The proof",
            "title": "The three releases, with a schema",
            "text": "Each release, played again on this milestone's pipeline, and measured.",
            "points": [], "words": [], "steps": proof_steps(),
        },
        {
            "id": "price", "tone": "fault", "scene": "m4", "mode": "closeup", "kicker": "The price",
            "title": "What a schema costs",
            "text": "A container, some speed, and a rule that two teams must keep.",
            "issue": "One more container to run. Decoding and the contract cost a little speed. And a release needs an order.",
            "fix": "Not fixed: it is the price. Smaller messages are part of what it buys back.",
            "points": [], "words": [], "steps": price_steps(),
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
    """What milestone 4 changed: milestone 3 next to milestone 4, measured."""
    one = lambda name: measured(3, name)  # noqa: E731
    two = lambda name: measured(4, name)  # noqa: E731
    m3, f = milestone_3(), facts()
    released, cents = f["released"]["run"], f["cents"]["run"]
    gap = two("middle")["value"] - one("middle")["value"]
    faster = two("backlog_one")["value"] >= one("backlog_one")["value"]
    return [
        {
            "ask": "The app adds a field. Is anything lost?",
            "before": f"lost {m3['new_field']['lost']}", "after": f"lost {released.result['lost']}",
            "verdict": _verdict(m3["new_field"]["lost"], released.result["lost"]),
            "problem": "Nothing broke, by luck: nobody checked the change.",
            "fix": "Version 2, with a default, was checked by the registry and accepted (part 2).",
        },
        {
            "ask": "The app renames `amount`. How many are never counted?",
            "before": f"{m3['renamed']['never_counted']:,}", "after": f"{released.never_counted}",
            "verdict": _verdict(m3["renamed"]["never_counted"], released.never_counted),
            "problem": "Every message after 12:35 had no amount, and was set aside (part 3).",
            "fix": "The registry refused version 3. The release was stopped before any message was sent in it.",
        },
        {
            "ask": "The app sends cents. How many dashboard cells are wrong?",
            "before": f"{m3['cents']['wrong_cells']}", "after": f"{cents.result['money_per_minute']['right_count_wrong_amount']}",
            "verdict": _verdict(m3["cents"]["wrong_cells"], cents.result["money_per_minute"]["right_count_wrong_amount"]),
            "problem": f"Counted as dollars, 100 times too high, with every check green. {m3['cents']['below_zero']} wallets below zero (part 4).",
            "fix": f"The data contract set aside {cents.set_aside} messages with the rule they broke. Fixed and sent again, each was counted once.",
        },
        {
            "ask": "How big is one message?",
            "before": f"{two('message_bytes')['json_bytes']} bytes, JSON", "after": f"{two('message_bytes')['value']} bytes, Avro",
            "verdict": _verdict(two("message_bytes")["json_bytes"], two("message_bytes")["value"]),
            "problem": "Every message carries every field name, as text.",
            "fix": "Avro carries only the values, and the schema id. The names are in the registry.",
        },
        {
            "ask": "How old is the number?",
            "before": f"half within {one('middle')['value']} s", "after": f"half within {two('middle')['value']} s",
            "verdict": {"word": "about the same", "tone": "same"} if abs(gap) <= ABOUT_THE_SAME_SECONDS else _verdict(one("middle")["value"], two("middle")["value"]),
            "problem": "From the tap on the phone to the store. Most of it is the phone itself.",
            "fix": f"Decoding and the contract add {gap:+.2f} s in the middle.",
        },
        {
            "ask": "30,000 messages wait. How fast does one reader count them?",
            "before": f"{one('backlog_one')['value']:,} a second", "after": f"{two('backlog_one')['value']:,} a second",
            "verdict": {"word": "better", "tone": "good"} if faster else {"word": "worse: the price", "tone": "bad"},
            "problem": "Parse JSON, check the fields, count once.",
            "fix": "Decode Avro, check the contract, count once. Measured on the same laptop.",
        },
        {
            "ask": "What does it run?",
            "before": f"{one('containers')['value']} containers, {one('memory')['value']:,} MB", "after": f"{two('containers')['value']} containers, {two('memory')['value']:,} MB",
            "verdict": _verdict(one("containers")["value"], two("containers")["value"]),
            "problem": "Two brokers, Postgres, Grafana, and three readers.",
            "fix": "And the schema registry.",
        },
        {
            "ask": "What must the person on call check?",
            "before": f"{one('on_call')['value']} things", "after": f"{two('on_call')['value']} things",
            "verdict": _verdict(one("on_call")["value"], two("on_call")["value"]),
            "problem": "The brokers, the copies, the readers, the lag, the store, the dead-letter queue.",
            "fix": "Also: is the registry up, and did the last release pass it?",
        },
        {
            "ask": "How much code of our own?",
            "before": f"{one('lines')['value']} lines", "after": f"{two('lines')['value']} lines",
            "verdict": _verdict(one("lines")["value"], two("lines")["value"]),
            "problem": "Count once, retry, set aside, replay.",
            "fix": "The schemas, the contract, the registry, and Avro in and out.",
        },
    ]


@lru_cache(maxsize=1)
def _built() -> str:
    f = facts()
    names = sorted(MERCHANTS)
    categories = ["", "cafe", "groceries", "pharmacy", "restaurant", "transport"]
    partition_of = f["quiet"]["run"].partition_of
    data = {
        "milestone": 4,
        "of": 7,
        "title": "The message changes shape",
        "lede": "Milestone 3 counts every transaction once, as long as every message looks the way it did on the day the reader was written. "
        "This page plays the app team's releases on it: a new field, a rename, and cents where dollars were meant. Then a schema, a registry and a contract, and what they cost.",
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "scenes": {
            "m3": {"kind": "kafka", "shared": False, "lanes": 3, "sender": "send, JSON", "transport": "Kafka + dead-letter queue", "processor": "guess the shape", "store": "Postgres", "reader_lines": ["1 check fields", "2 count, once", "3 commit, every 50"], "parts": ["dlq", "ids"], "dlq": "0"},
            "m4": {"kind": "kafka", "shared": False, "lanes": 3, "sender": "send, Avro v2", "transport": "Kafka + registry", "processor": "read by schema", "store": "Postgres", "reader_lines": ["1 schema, contract", "2 count, once", "3 commit, every 50"], "parts": ["registry", "dlq", "ids"], "dlq": "0", "registry": [[1, "ok"], [2, "ok"]]},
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
    f, m3 = facts(), milestone_3()
    runs = [
        {"what": "Milestone 3: JSON, no schema", "drill": "The app adds a field", **{k: m3["new_field"][k] for k in ("counted", "never_counted", "set_aside", "wrong_cells")}, "bad": False},
        {"what": "Milestone 3: JSON, no schema", "drill": "The app renames amount", **{k: m3["renamed"][k] for k in ("counted", "never_counted", "set_aside", "wrong_cells")}, "bad": True},
        {"what": "Milestone 3: JSON, no schema", "drill": "The app sends cents", **{k: m3["cents"][k] for k in ("counted", "never_counted", "set_aside", "wrong_cells")}, "bad": True},
    ]
    for name, what, drill, good in (
        ("quiet", "Avro, a schema", "A quiet day", True), ("released", "Avro, a schema", "Both releases: the rename refused", True),
        ("cents", "Avro, a schema, the contract", "The app sends cents", False), ("fixed", "The same, and the fix sent again", "The app sends cents", True),
        ("crash", "Avro, a schema", "A reader crashes three times", True), ("broken", "Avro, a schema", "A cut-off message, fixed and sent again", True),
    ):
        run = f[name]["run"]
        runs.append({"what": what, "drill": drill, "counted": run.counted, "never_counted": run.never_counted, "set_aside": run.set_aside,
                     "wrong_cells": run.result["money_per_minute"]["right_count_wrong_amount"], "good": good})  # fmt: skip
    size = measured(4, "message_bytes")
    notebooks = len(list((MILESTONE_DIR / "notebooks").glob("0*.ipynb")))
    released = f["released"]["run"]
    return {
        "question": QUESTION,
        "was_wrong": WAS_WRONG,
        "problems": [
            {"title": "The app adds a field", "before": f"lost {m3['new_field']['lost']}, by luck", "need": "The shape written down, and a rule", "word": "Schema, default value", "after": "version 2 accepted, lost " + str(released.result["lost"])},
            {"title": "The app renames amount", "before": f"{m3['renamed']['never_counted']:,} never counted", "need": "Refuse a breaking change before it ships", "word": "Schema registry, compatibility", "after": "version 3 refused, never counted " + str(released.never_counted)},
            {"title": "The app sends cents", "before": f"{m3['cents']['wrong_cells']} wrong cells, every check green", "need": "Rules about what a value means", "word": "Data contract", "after": f"wrong cells {f['cents']['run'].result['money_per_minute']['right_count_wrong_amount']}, fixed and sent again"},
        ],
        "versions": [
            {"version": 1, "change": "The eight fields of milestones 1 to 3", "result": "Registered at the start", "good": True},
            {"version": 2, "change": "A new field, `channel`, with the default \"unknown\"", "result": "Accepted: it reads every version 1 message", "good": True},
            {"version": 3, "change": "`amount` renamed `amount_cents`, a whole number, no default", "result": "Refused: it cannot read older messages", "good": False},
        ],
        "contract": [rule for rule, _ in schemas.CONTRACT],
        "size": {"avro": size["value"], "json": size["json_bytes"]},
        "runs": runs,
        "before": BEFORE,
        "after": AFTER,
        "strips": STRIPS,
        "changed": changed(),
        "learned": [{"title": title, "text": text} for title, text in LEARNED],
        "words": [{"term": term, "meaning": meaning} for term, meaning in WORDS.items()],
        "quiz": QUIZ,
        "still_wrong": STILL_WRONG,
        "next": NEXT,
        "numbers": {"notebooks": notebooks, "tests": _tests() if tests is None else tests, "drills": 4, "planted_cases_fixed": 2, "words": len(WORDS)},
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
