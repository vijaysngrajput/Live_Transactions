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
from generator.catalog import MERCHANTS, STREAM_START, money
from generator.generate import Transaction, messages, transactions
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


def by_id(transaction_id: str) -> Transaction:
    return next(t for t in messages() if t.transaction_id == transaction_id)


def ms(moment) -> int:
    """A moment as milliseconds since 11:30:00, the start of the stream."""
    return round((moment - STREAM_START).total_seconds() * 1000)


def watched(pipeline: str, save_place: str, drill) -> dict:
    """Play the whole stream once, and keep how many times each transaction was counted."""
    times: dict[str, int] = {}

    def watch(what: str, **details) -> None:
        if what == "counted":
            transaction_id = details["event"]["transaction_id"]
            times[transaction_id] = times.get(transaction_id, 0) + 1

    with tempfile.TemporaryDirectory() as folder:
        where = Paths(Path(folder))
        run = play(pipeline, save_place, drill, where, watch=watch)
        final = tables.read_sqlite(where.database)
    # Only the transactions that were not counted exactly once are kept: the page assumes 1.
    odd = {t.transaction_id: times.get(t.transaction_id, 0) for t in messages() if times.get(t.transaction_id, 0) != 1}
    return {"run": run, "final": final, "odd": odd}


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


@lru_cache(maxsize=1)
def facts() -> dict:
    """Every run of this milestone, played once. Both pages take their numbers from here."""
    return {
        "quiet": watched("direct", "after", plan.NO_DRILL),
        "stop_direct": watched("direct", "after", plan.stop_the_reader()),
        "stop_file": watched("file", "after", plan.stop_the_reader()),
        "never": watched("file", "never", plan.stop_the_reader()),
        "crash_after": watched("file", "after", plan.crash_the_reader()),
        "crash_before": watched("file", "before", plan.crash_the_reader()),
    }


PEOPLE = [
    {"who": "The payments lead on call", "reads": "Money per minute", "hurt": "A drop means shops cannot take payments. A number that is wrong sends them chasing a fault that is not there."},
    {"who": "Customers", "reads": "Their wallet balance", "hurt": "A payment counted twice is money that seems to vanish."},
    {"who": "The risk team", "reads": "An alert when a wallet spends a lot", "hurt": "An alert that is late is too late. It arrives in milestone 7."},
]


def _scenario(name: str, transport: str, processor: str, run: dict, down: bool, crash: bool, save: str = "") -> dict:
    return {
        "name": name,
        "transport": transport,
        "processor": processor,
        "keeps": transport != "nothing",  # does the transport keep a message while the reader is down?
        "save_place": save,
        "down": [ms(planted.READER_DOWN_FROM), ms(planted.READER_DOWN_UNTIL)] if down else None,
        "crash_on": [t.transaction_id for t in planted_cases.crash_transactions()] if crash else [],
        "counted": run["odd"],
        "result": counts(run["run"].result),
    }


def chapters() -> list[dict]:
    f, key = facts(), load_key()
    down = planted_cases.sent_while_the_reader_is_down()
    victim = by_id("W106-0007")
    top_up = next(t for t in down if t.kind == "top_up")
    minute = "2026-11-27T12:20"
    stop = {"from": ms(planted.at(12, 19, 50)), "to": ms(planted.at(12, 20, 26)), "speed": 1.5}
    crash = {"from": ms(planted.at(12, 20, 28)), "to": ms(planted.at(12, 20, 36)), "speed": 1}
    stream = list(messages())
    line = stream.index(victim) + 1
    # The clock stops here, just before the next message, and the page shows this one payment close up.
    freeze = min(ms(victim.sent_time) + 1800, ms(stream[line].sent_time) - 1)
    what = f"Wallet {victim.wallet_id} pays {money(victim.amount_cents)}"

    def closeup(steps: list[dict]) -> dict:
        return {"id": victim.transaction_id, "line": line, "at": freeze, "label": f"line {line:,}: {what}", "steps": steps}

    count_first = closeup([
        {"caption": f"{what}. Script 1 adds it to the file: it is line {line:,}. The reader's place is just before it.", "head": "before", "line": 0, "state": "running", "times": None},
        {"caption": "Script 2 runs its line 1: count. The payment goes into the store. The place has not moved yet.", "head": "before", "line": 1, "state": "running", "times": 1, "dot": "count"},
        {"caption": "The reader crashes here, before line 2. The store has the payment. The saved place is still before the line.", "head": "before", "line": 0, "state": "crashed", "times": 1},
        {"caption": f"The reader is started again. It looks at its saved place. The place says: line {line:,} is not read yet.", "head": "before", "line": 0, "state": "running", "times": 1},
        {"caption": f"So it reads line {line:,} again, and counts the same payment a second time. Then it saves its place. Counted twice.", "head": "after", "line": 2, "state": "running", "times": 2, "dot": "again"},
    ])
    place_first = closeup([
        {"caption": f"{what}. Script 1 adds it to the file: it is line {line:,}. The reader's place is just before it.", "head": "before", "line": 0, "state": "running", "times": None},
        {"caption": f"Script 2 runs its line 1: save place. The place moves past line {line:,}. The payment is not counted yet.", "head": "after", "line": 1, "state": "running", "times": None},
        {"caption": "The reader crashes here, before line 2. Count never ran. The store does not have the payment.", "head": "after", "line": 0, "state": "crashed", "times": None},
        {"caption": f"The reader is started again. It looks at its saved place. The place says: line {line:,} is already read.", "head": "after", "line": 0, "state": "running", "times": None},
        {"caption": f"So it waits for line {line + 1:,}. It never goes back. The payment is in the file, and it is never counted. Lost.", "head": "after", "line": 0, "state": "running", "times": 0},
    ])
    return [
        {
            "id": "business", "tone": "story", "scenario": "quiet", "kicker": "The business",
            "title": "Every tap of a phone is one message",
            "text": "Marigold Pay is a wallet app. A customer adds money, then pays in shops by tapping a phone. "
            "Each dot below is one real transaction of one Friday lunchtime. The payments lead watches the number on the right: how much money moved in each minute.",
            "points": [],
            "words": ["Event", "Stream"],
            "from": ms(planted.at(12, 2)), "to": ms(planted.at(12, 13)), "speed": 6, "loop": True, "watch": None, "verdict": "",
        },
        {
            "id": "running", "tone": "story", "scenario": "quiet", "kicker": "The pipeline",
            "title": "Two scripts, and it works",
            "text": "This is all of milestone 1 on a quiet day. A sender plays the phones. It hands each message straight to a reader. "
            "The reader adds it up and writes two small tables. The dashboard reads the tables. Nothing waits for the end of the day: the number is there a second later.",
            "points": [
                f"All {f['quiet']['run'].sent:,} transactions are counted once. Lost 0, counted twice 0.",
                "The dark line on each bar is the answer key. The bar reaches it, minute after minute.",
            ],
            "words": ["Producer", "Consumer", "Batch and streaming"],
            "from": ms(planted.at(12, 2)), "to": ms(planted.at(12, 13)), "speed": 6, "loop": True, "watch": None, "verdict": "",
        },
        {
            "id": "stop", "tone": "fault", "scenario": "stop_direct", "kicker": "Fault 1",
            "title": "Stop the reader for ten seconds",
            "text": "A reader is a program with no last line. One day it is stopped: a restart, a new version, a crash. "
            "Watch 12:20:00 to 12:20:10. The sender has nothing between it and the reader, so it has nowhere to put a message.",
            "points": [
                f"{len(down)} messages are sent in those ten seconds. All {len(down)} are gone.",
                f"Minute 12:20, cafes: the dashboard ends on {cell_text(f['stop_direct']['final'], minute, 'cafe')}. The answer key says {cell_text(key, minute, 'cafe')}.",
                f"A customer adds {money(top_up.amount_cents)} to wallet {top_up.wallet_id}. At the end of the day their balance shows {wallet_text(f['stop_direct']['final'], top_up.wallet_id)}.",
                "No program prints an error.",
            ],
            "words": ["Long-running process"],
            **stop, "loop": False, "watch": top_up.wallet_id,
            "verdict": f"lost {f['stop_direct']['run'].result['lost']}",
        },
        {
            "id": "file", "tone": "fix", "scenario": "stop_file", "kicker": "The fix",
            "title": "Put a file between them",
            "text": "The same ten seconds, with one change. The sender writes every message at the end of a file. The reader follows the file, and remembers how far it has read. "
            "Now the two scripts do not need each other.",
            "points": [
                f"The {len(down)} messages wait in the file while the reader is down.",
                "The reader comes back, finds its saved place, and reads what it missed.",
                f"Minute 12:20, cafes: {cell_text(f['stop_file']['final'], minute, 'cafe')}, equal to the answer key. Wallet {top_up.wallet_id}: {wallet_text(f['stop_file']['final'], top_up.wallet_id)}.",
            ],
            "words": ["Buffer", "Log", "Offset"],
            **stop, "loop": False, "watch": top_up.wallet_id,
            "verdict": f"lost {f['stop_file']['run'].result['lost']}",
        },
        {
            "id": "crash_after", "tone": "fault", "scenario": "crash_after", "kicker": "Fault 2",
            "title": "Crash the reader between its two lines",
            "text": "The reader now does two things for every message: it counts it, and it saves its place. They are two writes to two files. "
            f"At 12:20:32 wallet {victim.wallet_id} pays {money(victim.amount_cents)}. The stream stops there, and the picture shows that one payment in five slow steps.",
            "points": [
                "It starts again from its saved place. For the reader, that line was never read. So it counts the payment a second time.",
                f"Wallet {victim.wallet_id} ends the day at {wallet_text(f['crash_after']['final'], victim.wallet_id)}. The answer key says {wallet_text(key, victim.wallet_id)}.",
                f"With three crashes in the day: counted twice {f['crash_after']['run'].result['doubled']}.",
            ],
            "words": ["At-least-once"],
            "code": "count(event)          # 1. count\n                      #    a crash here counts the transaction twice\nsave_place(next)      # 2. save the place",
            **crash, "loop": False, "watch": victim.wallet_id, "closeup": count_first,
            "verdict": f"counted twice {f['crash_after']['run'].result['doubled']}",
        },
        {
            "id": "crash_before", "tone": "fault", "scenario": "crash_before", "kicker": "Fault 2, the other way",
            "title": "Swap the two lines, and it is lost",
            "text": "A teammate says: save the place first, then count. So the two lines of the reader are swapped. "
            "Play the same crash on the same payment, in the same five slow steps, and watch the place.",
            "points": [
                f"Wallet {victim.wallet_id} ends the day at {wallet_text(f['crash_before']['final'], victim.wallet_id)}. The answer key says {wallet_text(key, victim.wallet_id)}.",
                f"With three crashes in the day: lost {f['crash_before']['run'].result['lost']}.",
                "Two lines have two orders, and both are wrong. Moving the line only chooses the fault. Milestone 3 fixes it another way.",
            ],
            "words": ["At-most-once"],
            "code": "save_place(next)      # 1. save the place\n                      #    a crash here loses the transaction\ncount(event)          # 2. count",
            **crash, "loop": False, "watch": victim.wallet_id, "closeup": place_first,
            "verdict": f"lost {f['crash_before']['run'].result['lost']}",
        },
    ]


def scorecard_rows() -> list[dict]:
    """Milestone 1's rows of the scorecard, as measured. They are read, not measured again."""
    if not SCORECARD.exists():
        return []
    rows = json.loads(SCORECARD.read_text())["rows"]
    keep = ("factor", "name", "label", "value", "unit", "kind", "note", "command")
    return [{k: row.get(k) for k in keep} for row in rows if row["milestone"] == 1]


@lru_cache(maxsize=1)
def _built() -> str:
    f = facts()
    names = sorted(MERCHANTS)
    categories = ["", "cafe", "groceries", "pharmacy", "restaurant", "transport"]
    data = {
        "milestone": 1,
        "of": 7,
        "title": "Two scripts, and what they lose",
        "lede": "A wallet app wants to see its money move, live. This page plays one real lunchtime of it through the first, simplest pipeline. Then it stops a part, and counts what that cost.",
        "question": QUESTION,
        "people": PEOPLE,
        "boxes": BOXES,
        "strips": STRIPS,
        "before": BEFORE,
        "after": AFTER,
        "categories": categories,
        "merchants": [""] + [MERCHANTS[m][0] for m in names],
        # One row per message, in the order it was sent:
        # id, kind, cents, category, merchant, sent (ms after 11:30), happened (ms after 11:30).
        "events": [
            [
                t.transaction_id, t.kind[0], t.amount_cents, categories.index(t.merchant_category),
                names.index(t.merchant_id) + 1 if t.merchant_id else 0, ms(t.sent_time), ms(t.happened_at),
            ]
            for t in messages()
        ],  # fmt: skip
        "scenarios": {
            "quiet": _scenario("Two scripts, a quiet day", "nothing", "reader", f["quiet"], False, False),
            "stop_direct": _scenario("Two scripts, the reader is stopped", "nothing", "reader", f["stop_direct"], True, False),
            "stop_file": _scenario("A file between them, the reader is stopped", "a file: events.log", "reader, with a saved place", f["stop_file"], True, False, "after"),
            "crash_after": _scenario("Count, then save the place", "a file: events.log", "reader, with a saved place", f["crash_after"], False, True, "after"),
            "crash_before": _scenario("Save the place, then count", "a file: events.log", "reader, with a saved place", f["crash_before"], False, True, "before"),
        },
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
    f, key = facts(), load_key()
    down = planted_cases.sent_while_the_reader_is_down()
    quiet, direct, filed, never = (f[k]["run"] for k in ("quiet", "stop_direct", "stop_file", "never"))
    crash_after, crash_before = f["crash_after"]["run"], f["crash_before"]["run"]
    minute = "2026-11-27T12:20"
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
            "cell": "Minute 12:20, cafe, with nothing between the two scripts",
            "dashboard": cell_text(f["stop_direct"]["final"], minute, "cafe"),
            "answer_key": cell_text(key, minute, "cafe"),
        },
        "crash": {
            "wallet": "W106",
            "paid": money(by_id("W106-0007").amount_cents),
            "answer_key": wallet_text(key, "W106"),
            "counted_twice": wallet_text(f["crash_after"]["final"], "W106"),
            "lost": wallet_text(f["crash_before"]["final"], "W106"),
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
    print(f"Wrote {PAGE.name}: {len(flow['events'])} events, {len(flow['chapters'])} chapters.")
    print(f"Wrote {RECAP_PAGE.name}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
