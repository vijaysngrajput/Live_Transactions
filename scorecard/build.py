"""Build the scorecard: one row per milestone and factor.

    uv run python -m scorecard measure --milestone 1    run the drills and the measurements, write scorecard.json
    uv run python -m scorecard page                     write scorecard.json into scorecard.html
    uv run python -m scorecard page --check             fail if the page is out of date

Six factors, the same for every milestone:

    correct    does the dashboard equal the answer key?
    fresh      how old is the number on the dashboard?
    fast       how many transactions per second before it falls behind?
    survives   what happens when a part is stopped?
    cost       what does it use?
    effort     what must a person know and do to run it?

A number is measured, or it is marked as an estimate. Never both. A cloud cost is always an
estimate: a laptop cannot measure it.
"""

import json
import platform
import re
from datetime import date
from pathlib import Path

from drills import crash_the_reader, milestones, stop_the_reader

FOLDER = Path(__file__).resolve().parent
JSON_FILE = FOLDER / "scorecard.json"
PAGE = FOLDER / "scorecard.html"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)

FACTORS = [
    {"id": "correct", "name": "Correct", "question": "Does the dashboard equal the answer key?"},
    {"id": "fresh", "name": "Fresh", "question": "How old is the number on the dashboard?"},
    {"id": "fast", "name": "Fast", "question": "How many transactions per second can it take before it falls behind?"},
    {"id": "survives", "name": "Survives", "question": "What happens when a part is stopped?"},
    {"id": "cost", "name": "Cost", "question": "What does it use?"},
    {"id": "effort", "name": "Effort", "question": "What must a person know and do to run it?"},
]

MILESTONES = [
    {"milestone": 1, "name": "Two scripts", "tools": "Plain Python, a file, SQLite"},
    {"milestone": 2, "name": "Kafka", "tools": "Kafka"},
    {"milestone": 3, "name": "Counted once", "tools": "Kafka, retries, a dead-letter queue"},
    {"milestone": 4, "name": "Schemas", "tools": "A schema registry"},
    {"milestone": 5, "name": "Spark", "tools": "PySpark Structured Streaming"},
    {"milestone": 6, "name": "Flink", "tools": "Apache Flink"},
    {"milestone": 7, "name": "Live", "tools": "ClickHouse, Grafana, alerts"},
]

# The only price used so far. It was read from a page, on a date. It is not from memory.
SMALL_SERVER = {
    "what": "One small cloud server (AWS EC2 t4g.nano, 2 vCPU, 0.5 GB), running all month",
    "dollars_per_hour": 0.0042,
    "hours_per_month": 730,
    "link": "https://instances.vantage.sh/aws/ec2/t4g.nano",
    "date": "2026-11-28",
    "note": "The price is from a third-party page that lists AWS prices. AWS's own price page "
    "did not show the number when it was read. The page does not name the region. "
    "The disk is not in the sum: its price could not be read that day.",
}


def _row(milestone, factor, name, label, value, unit, kind="measured", command="", note="", **more) -> dict:
    return {
        "milestone": milestone, "factor": factor, "name": name, "label": label, "value": value,
        "unit": unit, "kind": kind, "command": command, "note": note, **more,
    }  # fmt: skip


def measure_milestone_1(quick: bool = False) -> list[dict]:
    """Every row of milestone 1. `quick` plays the freshness run 20 times faster: for a test only."""
    code = milestones.load(1)
    measure = milestones.load(1, "marigold_pipeline.measure")
    m, rows = 1, []
    play = "uv run python -m marigold_pipeline play --pipeline file"

    quiet = code.play("file", "after").result
    for name, label in (("lost", "Lost"), ("doubled", "Counted twice"), ("wrong_minute", "Wrong minute")):
        note = "The two phones that were offline. Nothing in this milestone looks at event_time." if name == "wrong_minute" else "A quiet day: nothing is stopped."
        rows.append(_row(m, "correct", name, label, quiet[name], "transactions", command=play, note=note))

    fresh = measure.freshness(speed=20.0 if quick else 1.0)
    command = "uv run python -m drills.freshness --milestone 1"
    where = f"Minutes {fresh['from']} to {fresh['to']} of the stream, played at real speed: {fresh['transactions']} transactions."
    rows.append(_row(m, "fresh", "middle", "The middle value", fresh["middle_seconds"], "seconds", command=command, note=where + " Most of it is the phone: it takes up to 0.9 seconds to send."))
    rows.append(_row(m, "fresh", "slowest_1_in_100", "The slowest 1 in 100", fresh["slowest_1_in_100_seconds"], "seconds", command=command, note="A phone that was offline. The pipeline cannot make that faster. It can only put the money in the right minute, and it does not yet."))

    fast = measure.load()
    command = "uv run python -m drills.load --milestone 1"
    rows.append(_row(m, "fast", "holds", "Keeps up at", fast["holds_per_second"], "transactions per second", command=command, note="One reader, one file. It saves to the store and saves its place for every single transaction."))
    rows.append(_row(m, "fast", "falls_behind_at", "Falls behind at", fast["falls_behind_at_per_second"], "transactions per second", command=command, note="There is no way to add a second reader: two readers would both count every line."))

    direct = stop_the_reader.run(1, "direct").result
    stopped = stop_the_reader.run(1, "file").result
    after = crash_the_reader.run(1, "after").result
    before = crash_the_reader.run(1, "before").result
    rows.append(_row(m, "survives", "stop_reader_before", "Stop the reader for 10 seconds, with nothing between the two scripts", f"lost {direct['lost']}", "transactions", command="uv run python -m drills.stop_the_reader --milestone 1 --pipeline direct", note="Where this milestone starts.", lost=direct["lost"], doubled=direct["doubled"]))
    rows.append(_row(m, "survives", "stop_reader", "Stop the reader for 10 seconds", f"lost {stopped['lost']}, counted twice {stopped['doubled']}", "transactions", command="uv run python -m drills.stop_the_reader --milestone 1 --pipeline file", note="The file keeps what the reader missed.", lost=stopped["lost"], doubled=stopped["doubled"]))
    rows.append(_row(m, "survives", "crash_reader", "Crash the reader 3 times, between its two lines", f"counted twice {after['doubled']}", "transactions", command="uv run python -m drills.crash_the_reader --milestone 1 --save-place after", note=f"With the place saved first: lost {before['lost']}. No order of the two lines gives 0 and 0.", lost=after["lost"], doubled=after["doubled"], lost_if_place_first=before["lost"]))
    rows.append(_row(m, "survives", "stop_store", "Stop the store", None, "", kind="not_applicable", note="Not a drill yet. The store is a file that the reader opens itself. It cannot be down while the reader is up."))
    rows.append(_row(m, "survives", "stop_broker", "Stop the broker", None, "", kind="not_applicable", note="There is no broker yet. The events are one file on one disk. If the disk dies, the events die. This is not drilled: it would delete your file."))

    cost = measure.cost()
    command = "uv run python -m scorecard measure --milestone 1"
    rows.append(_row(m, "cost", "containers", "Containers", cost["containers"], "containers", command=command, note="No Docker in this milestone."))
    rows.append(_row(m, "cost", "memory", "Memory", round(cost["reader_memory_mb"] + cost["sender_memory_mb"]), "MB", command=command, note=f"The reader {cost['reader_memory_mb']:.0f} MB and the sender {cost['sender_memory_mb']:.0f} MB. Most of it is Python itself."))
    rows.append(_row(m, "cost", "disk", "Disk, for the 90 minutes", cost["disk_kb"], "kB", command=command, note=f"The events file is {cost['disk_bytes']['events.log'] // 1000} kB and it only grows. Nothing ever deletes old events."))
    monthly = round(SMALL_SERVER["dollars_per_hour"] * SMALL_SERVER["hours_per_month"], 2)
    rows.append(_row(m, "cost", "cloud", "In a cloud, per month", monthly, "US dollars", kind="estimate", note=f"{SMALL_SERVER['what']}: {SMALL_SERVER['dollars_per_hour']} dollars an hour x {SMALL_SERVER['hours_per_month']} hours. {SMALL_SERVER['note']}", link=SMALL_SERVER["link"], date=SMALL_SERVER["date"]))

    effort = measure.effort()
    rows.append(_row(m, "effort", "moving_parts", "Moving parts", effort["moving_parts"], "parts", command=command, note=", ".join(effort["the_parts"]).capitalize() + "."))
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments and empty lines are left out."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows


MEASURERS = {1: measure_milestone_1}

SUMMARY = {
    1: {
        "better": "Nothing is lost while the reader is down.",
        "worse": "Still loses or doubles on a crash.",
        "still_wrong": "One file on one disk, one reader. A second team cannot read it. It cannot be made faster. If the disk dies, the events die.",
    },
}


def machine() -> str:
    system = {"Darwin": "macOS", "Windows": "Windows", "Linux": "Linux"}.get(platform.system(), platform.system())
    version = platform.mac_ver()[0] or platform.release()
    return f"{system} {version}, {platform.machine()}, Python {platform.python_version()}"


def load_json() -> dict:
    if JSON_FILE.exists():
        return json.loads(JSON_FILE.read_text())
    return {"rows": [], "measured": {}}


def measure(milestone: int, quick: bool = False) -> dict:
    """Measure one milestone, and replace its rows in scorecard.json. Other milestones are kept."""
    if milestone not in MEASURERS:
        raise SystemExit(f"Milestone {milestone} is not built yet.")
    card = load_json()
    rows = [r for r in card["rows"] if r["milestone"] != milestone] + MEASURERS[milestone](quick)
    card = {
        "about": "One row per milestone and factor. `kind` says if a value was measured on a laptop or is an estimate. Run `command` to measure it again.",
        "factors": FACTORS,
        "milestones": [
            {**ms, "built": ms["milestone"] in MEASURERS, **SUMMARY.get(ms["milestone"], {})} for ms in MILESTONES
        ],
        "measured": {**card.get("measured", {}), str(milestone): {"on": machine(), "date": date.today().isoformat()}},
        "rows": sorted(rows, key=lambda r: r["milestone"]),
    }
    JSON_FILE.write_text(json.dumps(card, indent=1) + "\n")
    return card


def page_data() -> dict:
    return json.loads(MARKER.search(PAGE.read_text(encoding="utf-8")).group(2))


def write_page() -> None:
    html = PAGE.read_text(encoding="utf-8")
    block = "\n" + json.dumps(load_json(), indent=1) + "\n"
    PAGE.write_text(MARKER.sub(lambda m: m.group(1) + block + m.group(3), html, count=1), encoding="utf-8")
