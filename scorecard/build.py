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

from drills import (
    crash_the_reader,
    milestones,
    plan,
    stop_the_broker,
    stop_the_reader,
    stop_the_store,
)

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
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments, docstrings and empty lines are left out; SQL in a string counts."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows


# Read from the same third-party page, on the same day, as the price above.
SMALL_SERVERS = {
    "what": "Three small cloud servers (AWS EC2 t4g.small: two brokers, and one for the store and the board) and one smaller (t4g.micro, for the readers), running all month",
    "dollars_per_hour": 3 * 0.0168 + 0.0084,
    "hours_per_month": 730,
    "link": "https://instances.vantage.sh/aws/ec2/t4g.small",
    "date": "2026-11-28",
    "note": "The prices are from a third-party page that lists AWS prices: 0.0168 dollars an hour for t4g.small and 0.0084 for t4g.micro. "
    "The page does not name the region. Disks and network are not in the sum. A real cluster has three brokers or more.",
}


def _fast_rows_2(measure, quick: bool = False) -> list[dict]:
    """The "fast" rows of milestone 2: a steady rate that is raised, and a backlog that is emptied."""
    m = 2
    three = measure.load(rates=(500, 2000), seconds=3.0) if quick else measure.load()
    many, one = measure.drain(3, 6000 if quick else 30000), measure.drain(1, 6000 if quick else 30000)
    command = "uv run python -m drills.load --milestone 2"
    return [
        _row(m, "fast", "holds", "Keeps up at", three["holds_per_second"], "transactions per second", command=command, note="Three readers, one partition each. Each one writes to Postgres for every transaction, and commits to Kafka every 50. The steps were " + ", ".join(str(s["asked_per_second"]) for s in three["steps"]) + "."),
        _row(m, "fast", "falls_behind_at", "Falls behind at", three["falls_behind_at_per_second"], "transactions per second", command=command, note="To go faster: more partitions and more readers. That changes which partition a key goes to. Milestone 7."),
        _row(m, "fast", "backlog", "With a backlog waiting, three readers count", many["per_second"], "transactions per second", command=command + " --drain", note=f"{many['messages']:,} messages were in the topic before the readers started. They needed {many['seconds']} seconds."),
        _row(m, "fast", "backlog_one", "With the same backlog, one reader counts", one["per_second"], "transactions per second", command=command + " --drain --readers 1", note=f"One reader for all three partitions: {one['seconds']} seconds. Three readers are faster, and not three times faster: all of them wait for the same Postgres to write to the same disk."),
    ]


def measure_milestone_2(quick: bool = False) -> list[dict]:
    """Every row of milestone 2. It needs: docker compose --profile m2 up -d"""
    code = milestones.load(2)
    measure = milestones.load(2, "marigold_pipeline.measure")
    m, rows, space = 2, [], "m2_scorecard"
    play = "uv run python -m marigold_pipeline play"

    quiet = code.play(where=space)
    no_key = code.play(keyed=False, drill=plan.stop_one_reader(), where=space)
    notes = {
        "lost": "A quiet day: nothing is stopped.",
        "doubled": "The app sends one payment twice, four seconds apart, with the same id. The reader counts both. From this milestone that payment is in every run.",
        "wrong_minute": "The two phones that were offline. Still the minute of arrival.",
    }
    for name, label in (("lost", "Lost"), ("doubled", "Counted twice"), ("wrong_minute", "Wrong minute")):
        rows.append(_row(m, "correct", name, label, quiet.result[name], "transactions", command=play, note=notes[name]))
    in_order = {w: c for w, c in quiet.below_zero.items() if w != "W011"}
    rows.append(_row(m, "correct", "order", "Wallets seen below zero because of a wrong order", len(in_order), "wallets", command=play, note=f"With the wallet as the key. With no key it is {len(no_key.below_zero)} of 120: uv run python -m marigold_pipeline play --no-key --drill stop-one-reader"))

    fresh = measure.freshness(speed=20.0 if quick else 1.0)
    command = "uv run python -m drills.freshness --milestone 2"
    where = f"Minutes {fresh['from']} to {fresh['to']} of the stream, played at real speed: {fresh['transactions']} transactions."
    rows.append(_row(m, "fresh", "middle", "The middle value", fresh["middle_seconds"], "seconds", command=command, note=where + " Three real readers in one group."))
    rows.append(_row(m, "fresh", "slowest_1_in_100", "The slowest 1 in 100", fresh["slowest_1_in_100_seconds"], "seconds", command=command, note="A phone that was offline. Kafka cannot make a phone send sooner."))

    rows += _fast_rows_2(measure, quick)

    stopped = stop_the_reader.run(2, folder=space).result
    crashed = crash_the_reader.run(2, folder=space).result
    joined = code.play(drill=plan.a_reader_joins(), where=space).result
    broken_run = code.play(drill=plan.a_broken_message(), where=space)
    broken = broken_run.result
    rows.append(_row(m, "survives", "stop_reader", "Stop the reader for 10 seconds", f"lost {stopped['lost']}, counted twice {stopped['doubled']}", "transactions", command="uv run python -m drills.stop_the_reader --milestone 2", note="All three readers are stopped. Kafka keeps what they missed. The 1 is the payment the app sends twice.", lost=stopped["lost"], doubled=stopped["doubled"]))
    rows.append(_row(m, "survives", "crash_reader", "Crash the reader 3 times, between its two lines", f"counted twice {crashed['doubled']}", "transactions", command="uv run python -m drills.crash_the_reader --milestone 2", note="Worse than milestone 1, where it was 3. A reader now commits every 50 messages, so a crash reads up to 50 again. We pay that for speed.", lost=crashed["lost"], doubled=crashed["doubled"]))
    rows.append(_row(m, "survives", "reader_joins", "A second reader joins the group", f"counted twice {joined['doubled']}", "transactions", command=play + " --drill a-reader-joins", note="A rebalance. What was counted and not committed is read again by whoever has the partition now.", lost=joined["lost"], doubled=joined["doubled"]))
    rows.append(_row(m, "survives", "broken_message", "One message is not valid", f"lost {broken_run.never_counted}, counted twice {broken_run.counted_again}", "transactions", command=play + " --drill a-broken-message", note=f"The reader of that partition crashes on it every time it is started. Everything behind the message is never counted. These two numbers are exact: the run knows every message it sent. The compare script sees only totals per wallet, and says {broken['lost']} and {broken['doubled']}: in a wallet that both loses and doubles, one hides the other.", lost=broken_run.never_counted, doubled=broken_run.counted_again))
    if not quick:
        store, broker = stop_the_store.run(2), stop_the_broker.run(2)
        rows.append(_row(m, "survives", "stop_store", "Stop the store", f"lost {store['lost']}, counted twice {store['doubled']}", "transactions", command="uv run python -m drills.stop_the_store --milestone 2", note=f"Postgres was down for {store['down_seconds']} seconds, on real time. The readers crashed, and were started again by hand {store['reader_restarts']} times. Each start read again from its last commit.", lost=store["lost"], doubled=store["doubled"]))
        rows.append(_row(m, "survives", "stop_broker", "Stop the broker", f"lost {broker['lost']}, counted twice {broker['doubled']}", "transactions", command="uv run python -m drills.stop_the_broker --milestone 2", note=f"Broker 2 was down for {broker['down_seconds']} seconds, on real time. Broker 1 has a copy of every partition, and took over. No reader had to be restarted.", lost=broker["lost"], doubled=broker["doubled"]))

    cost = measure.cost()
    command = "uv run python -m scorecard measure --milestone 2"
    parts = ", ".join(f"{name.replace('marigold-', '')} {mb} MB" for name, mb in cost["container_memory_mb"].items())
    rows.append(_row(m, "cost", "containers", "Containers", cost["containers"], "containers", command=command, note="Two Kafka brokers, Postgres and Grafana."))
    rows.append(_row(m, "cost", "memory", "Memory", cost["memory_mb"], "MB", command=command, note=f"{parts}. And three readers of {cost['reader_memory_mb']:.0f} MB each. Milestone 1 used 46 MB."))
    rows.append(_row(m, "cost", "disk", "Disk, for the 90 minutes", cost["topic_kb_on_both_brokers"] + cost["tables_kb"], "kB", command=command, note=f"The topic is {cost['topic_kb_on_both_brokers']} kB, on both brokers together. The two tables are {cost['tables_kb']} kB."))
    monthly = round(SMALL_SERVERS["dollars_per_hour"] * SMALL_SERVERS["hours_per_month"], 2)
    rows.append(_row(m, "cost", "cloud", "In a cloud, per month", monthly, "US dollars", kind="estimate", note=f"{SMALL_SERVERS['what']}: {SMALL_SERVERS['dollars_per_hour']:.4f} dollars an hour x {SMALL_SERVERS['hours_per_month']} hours. {SMALL_SERVERS['note']}", link=SMALL_SERVERS["link"], date=SMALL_SERVERS["date"]))

    effort = measure.effort()
    rows.append(_row(m, "effort", "moving_parts", "Moving parts", effort["moving_parts"], "parts", command=command, note=", ".join(effort["the_parts"]).capitalize() + "."))
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments, docstrings and empty lines are left out; SQL in a string counts."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows


def measure_milestone_3(quick: bool = False) -> list[dict]:
    """Every row of milestone 3. It needs: docker compose --profile m2 up -d"""
    code = milestones.load(3)
    measure = milestones.load(3, "marigold_pipeline.measure")
    m, rows, space = 3, [], "m3_scorecard"
    play = "uv run python -m marigold_pipeline play"

    quiet = code.play(where=space)
    notes = {
        "lost": "A quiet day: nothing is stopped.",
        "doubled": f"The app still sends one payment twice, with the same id. The reader met it again {quiet.seen_again} time, found its id already counted, and changed nothing.",
        "wrong_minute": "The two phones that were offline. Still the minute of arrival: milestone 5.",
    }
    for name, label in (("lost", "Lost"), ("doubled", "Counted twice"), ("wrong_minute", "Wrong minute")):
        rows.append(_row(m, "correct", name, label, quiet.result[name], "transactions", command=play, note=notes[name]))
    in_order = {w: c for w, c in quiet.below_zero.items()}
    rows.append(_row(m, "correct", "order", "Wallets seen below zero because of a wrong order", len(in_order), "wallets", command=play, note="With the wallet as the key, as in milestone 2."))

    fresh = measure.freshness(speed=20.0 if quick else 1.0)
    command = "uv run python -m drills.freshness --milestone 3"
    where = f"Minutes {fresh['from']} to {fresh['to']} of the stream, played at real speed: {fresh['transactions']} transactions."
    rows.append(_row(m, "fresh", "middle", "The middle value", fresh["middle_seconds"], "seconds", command=command, note=where + " Three real readers, counting once."))
    rows.append(_row(m, "fresh", "slowest_1_in_100", "The slowest 1 in 100", fresh["slowest_1_in_100_seconds"], "seconds", command=command, note="A phone that was offline."))

    three = measure.load(rates=(500, 2000), seconds=3.0) if quick else measure.load()
    backlog = 6000 if quick else 30000
    many, one, one_before = measure.drain(3, backlog), measure.drain(1, backlog), measure.drain(1, backlog, guarantee="at-least-once")
    command = "uv run python -m drills.load --milestone 3"
    steps = ", ".join(str(s["asked_per_second"]) for s in three["steps"])
    rows.append(_row(m, "fast", "holds", "Keeps up at", three["holds_per_second"], "transactions per second", command=command, note=f"Three readers. Each one checks the id and writes in one store transaction, and commits to Kafka every 50. The steps were {steps}."))
    rows.append(_row(m, "fast", "falls_behind_at", "Falls behind at", three["falls_behind_at_per_second"], "transactions per second", command=command, note="The same steps and the same rule as milestones 1 and 2."))
    rows.append(_row(m, "fast", "backlog", "With a backlog waiting, three readers count", many["per_second"], "transactions per second", command=command + " --drain", note=f"{many['messages']:,} messages were in the topic before the readers started. They needed {many['seconds']} seconds."))
    rows.append(_row(m, "fast", "backlog_one", "With the same backlog, one reader counts", one["per_second"], "transactions per second", command=command + " --drain --readers 1", note=f"One reader that counts once: {one['seconds']} seconds."))
    rows.append(_row(m, "fast", "backlog_one_before", "The same backlog, one reader counting milestone 2's way", one_before["per_second"], "transactions per second", command=command + " --drain --readers 1 --guarantee at-least-once", note=f"No id check: {one_before['seconds']} seconds. The difference with the row above is the price of counting once, measured on the same laptop, the same day."))

    stopped = stop_the_reader.run(3, folder=space).result
    crashed_run = code.play(drill=plan.crash_the_reader(), where=space)
    joined = code.play(drill=plan.a_reader_joins(), where=space)
    broken_run = code.play(drill=plan.a_broken_message(), where=space, replay_fixed=True)
    rows.append(_row(m, "survives", "stop_reader", "Stop the reader for 10 seconds", f"lost {stopped['lost']}, counted twice {stopped['doubled']}", "transactions", command="uv run python -m drills.stop_the_reader --milestone 3", note="All three readers are stopped. Kafka keeps what they missed.", lost=stopped["lost"], doubled=stopped["doubled"]))
    rows.append(_row(m, "survives", "crash_reader", "Crash the reader 3 times, between its two lines", f"counted twice {crashed_run.result['doubled']}", "transactions", command="uv run python -m drills.crash_the_reader --milestone 3", note=f"Each crash still reads again what was not committed: {crashed_run.seen_again} messages were met again in all. Their ids were already counted, so nothing changed. Milestone 2: 62, and the payment sent twice.", lost=crashed_run.result["lost"], doubled=crashed_run.result["doubled"], seen_again=crashed_run.seen_again))
    rows.append(_row(m, "survives", "reader_joins", "A second reader joins the group", f"counted twice {joined.result['doubled']}", "transactions", command=play + " --drill a-reader-joins", note=f"The rebalance still hands work in hand to the other reader: {joined.seen_again} messages met again, none counted again.", lost=joined.result["lost"], doubled=joined.result["doubled"], seen_again=joined.seen_again))
    rows.append(_row(m, "survives", "broken_message", "One message is not valid", f"lost {broken_run.never_counted}, counted twice {broken_run.counted_again}", "transactions", command=play + " --drill a-broken-message --replay-fixed", note=f"The message went to the dead-letter queue with its reason ({broken_run.set_aside} set aside), and the partition went on. The fixed payment was sent again by hand ({broken_run.replayed}) and counted once. Before the fix: 1 never counted.", lost=broken_run.never_counted, doubled=broken_run.counted_again, set_aside=broken_run.set_aside))
    if not quick:
        store, broker = stop_the_store.run(3), stop_the_broker.run(3)
        rows.append(_row(m, "survives", "stop_store", "Stop the store", f"lost {store['lost']}, counted twice {store['doubled']}", "transactions", command="uv run python -m drills.stop_the_store --milestone 3", note=f"Postgres was down for {store['down_seconds']} seconds, on real time. The readers waited and tried again. Started again by hand: {store['reader_restarts']}. This drill plays the 1,561 without the payment sent twice.", lost=store["lost"], doubled=store["doubled"]))
        rows.append(_row(m, "survives", "stop_broker", "Stop the broker", f"lost {broker['lost']}, counted twice {broker['doubled']}", "transactions", command="uv run python -m drills.stop_the_broker --milestone 3", note=f"The container of broker 2 was stopped for {broker['down_seconds']} seconds, on real time. Broker 1 has a copy of every partition. Both run on one laptop: no disk was broken.", lost=broker["lost"], doubled=broker["doubled"]))

    cost = measure.cost()
    command = "uv run python -m scorecard measure --milestone 3"
    parts = ", ".join(f"{name.replace('marigold-', '')} {mb} MB" for name, mb in cost["container_memory_mb"].items())
    rows.append(_row(m, "cost", "containers", "Containers", cost["containers"], "containers", command=command, note="The same four as milestone 2: two Kafka brokers, Postgres and Grafana. The dead-letter queue is one more topic, not one more container."))
    rows.append(_row(m, "cost", "memory", "Memory", cost["memory_mb"], "MB", command=command, note=f"{parts}. And three readers of {cost['reader_memory_mb']:.0f} MB each."))
    rows.append(_row(m, "cost", "disk", "Disk, for the 90 minutes", cost["topic_kb_on_both_brokers"] + cost["tables_kb"], "kB", command=command, note=f"The topic is {cost['topic_kb_on_both_brokers']} kB, on both brokers together. The three tables are {cost['tables_kb']} kB: one row per transaction id is new."))
    monthly = round(SMALL_SERVERS["dollars_per_hour"] * SMALL_SERVERS["hours_per_month"], 2)
    rows.append(_row(m, "cost", "cloud", "In a cloud, per month", monthly, "US dollars", kind="estimate", note=f"The same servers as milestone 2. {SMALL_SERVERS['what']}: {SMALL_SERVERS['dollars_per_hour']:.4f} dollars an hour x {SMALL_SERVERS['hours_per_month']} hours. {SMALL_SERVERS['note']}", link=SMALL_SERVERS["link"], date=SMALL_SERVERS["date"]))

    effort = measure.effort()
    rows.append(_row(m, "effort", "moving_parts", "Moving parts", effort["moving_parts"], "parts", command=command, note=", ".join(effort["the_parts"]).capitalize() + "."))
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments, docstrings and empty lines are left out; SQL in a string counts."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows



def measure_milestone_4(quick: bool = False) -> list[dict]:
    """Every row of milestone 4. It needs: docker compose --profile m2 up -d"""
    code = milestones.load(4)
    measure = milestones.load(4, "marigold_pipeline.measure")
    m, rows, space = 4, [], "m4_scorecard"
    play = "uv run python -m marigold_pipeline play"

    quiet = code.play(where=space)
    notes = {
        "lost": "A quiet day: nothing is stopped.",
        "doubled": f"The app still sends one payment twice, with the same id. The reader met it again {quiet.seen_again} time, found its id already counted, and changed nothing.",
        "wrong_minute": "The two phones that were offline. Still the minute of arrival: milestone 5.",
    }
    for name, label in (("lost", "Lost"), ("doubled", "Counted twice"), ("wrong_minute", "Wrong minute")):
        rows.append(_row(m, "correct", name, label, quiet.result[name], "transactions", command=play, note=notes[name]))
    released = code.play(where=space, releases=True)
    in_cents = code.play(where=space, releases=True, cents=True)
    fixed = code.play(where=space, releases=True, cents=True, replay_fixed=True)
    rows.append(_row(m, "correct", "releases", "The app's two releases: a new field at 12:30, a rename at 12:35", f"lost {released.result['lost']}, counted twice {released.result['doubled']}", "transactions", command=play + " --releases", note=f"The registry accepted version 2, the new field with a default, and refused version {', '.join(map(str, released.refused))}, the rename: the release was stopped before any message was sent in it. Milestone 3's reader lost 472 to the rename.", lost=released.result["lost"], doubled=released.result["doubled"], refused=released.refused))
    rows.append(_row(m, "correct", "wrong_amount", "Cents sent in amount: dashboard cells with a wrong amount", in_cents.result["money_per_minute"]["right_count_wrong_amount"], "cells", command=play + " --releases --cents", note=f"The data contract set aside {in_cents.set_aside} messages with the rule they broke, so no wrong amount reached the dashboard. Milestone 3 counted them all, 100 times too high: 115 wrong cells, and every check green. Fixed and sent again: lost {fixed.result['lost']}, counted twice {fixed.result['doubled']}.", set_aside=in_cents.set_aside, lost_after_fix=fixed.result["lost"]))
    in_order = {w: c for w, c in quiet.below_zero.items()}
    rows.append(_row(m, "correct", "order", "Wallets seen below zero because of a wrong order", len(in_order), "wallets", command=play, note="With the wallet as the key, as in milestone 2."))

    fresh = measure.freshness(speed=20.0 if quick else 1.0)
    command = "uv run python -m drills.freshness --milestone 4"
    where = f"Minutes {fresh['from']} to {fresh['to']} of the stream, played at real speed: {fresh['transactions']} transactions."
    rows.append(_row(m, "fresh", "middle", "The middle value", fresh["middle_seconds"], "seconds", command=command, note=where + " Three real readers, reading Avro."))
    rows.append(_row(m, "fresh", "slowest_1_in_100", "The slowest 1 in 100", fresh["slowest_1_in_100_seconds"], "seconds", command=command, note="A phone that was offline."))

    three = measure.load(rates=(500, 2000), seconds=3.0) if quick else measure.load()
    backlog = 6000 if quick else 30000
    many, one, one_before = measure.drain(3, backlog), measure.drain(1, backlog), measure.drain(1, backlog, guarantee="at-least-once")
    command = "uv run python -m drills.load --milestone 4"
    steps = ", ".join(str(s["asked_per_second"]) for s in three["steps"])
    rows.append(_row(m, "fast", "holds", "Keeps up at", three["holds_per_second"], "transactions per second", command=command, note=f"Three readers. Each one decodes Avro, checks the contract, counts once, and commits to Kafka every 50. The steps were {steps}."))
    rows.append(_row(m, "fast", "falls_behind_at", "Falls behind at", three["falls_behind_at_per_second"], "transactions per second", command=command, note="The same steps and the same rule as milestones 1 and 2."))
    rows.append(_row(m, "fast", "backlog", "With a backlog waiting, three readers count", many["per_second"], "transactions per second", command=command + " --drain", note=f"{many['messages']:,} messages were in the topic before the readers started. They needed {many['seconds']} seconds."))
    rows.append(_row(m, "fast", "backlog_one", "With the same backlog, one reader counts", one["per_second"], "transactions per second", command=command + " --drain --readers 1", note=f"One reader that decodes Avro, checks the contract and counts once: {one['seconds']} seconds."))
    rows.append(_row(m, "fast", "backlog_one_before", "The same backlog, one reader counting milestone 2's way", one_before["per_second"], "transactions per second", command=command + " --drain --readers 1 --guarantee at-least-once", note=f"No id check: {one_before['seconds']} seconds. The difference with the row above is the price of counting once, measured on the same laptop, the same day."))

    stopped = stop_the_reader.run(4, folder=space).result
    crashed_run = code.play(drill=plan.crash_the_reader(), where=space)
    joined = code.play(drill=plan.a_reader_joins(), where=space)
    broken_run = code.play(drill=plan.a_broken_message(), where=space, replay_fixed=True)
    rows.append(_row(m, "survives", "stop_reader", "Stop the reader for 10 seconds", f"lost {stopped['lost']}, counted twice {stopped['doubled']}", "transactions", command="uv run python -m drills.stop_the_reader --milestone 4", note="All three readers are stopped. Kafka keeps what they missed.", lost=stopped["lost"], doubled=stopped["doubled"]))
    rows.append(_row(m, "survives", "crash_reader", "Crash the reader 3 times, between its two lines", f"counted twice {crashed_run.result['doubled']}", "transactions", command="uv run python -m drills.crash_the_reader --milestone 4", note=f"Each crash still reads again what was not committed: {crashed_run.seen_again} messages were met again in all. Their ids were already counted, so nothing changed. Milestone 2: 62, and the payment sent twice.", lost=crashed_run.result["lost"], doubled=crashed_run.result["doubled"], seen_again=crashed_run.seen_again))
    rows.append(_row(m, "survives", "reader_joins", "A second reader joins the group", f"counted twice {joined.result['doubled']}", "transactions", command=play + " --drill a-reader-joins", note=f"The rebalance still hands work in hand to the other reader: {joined.seen_again} messages met again, none counted again.", lost=joined.result["lost"], doubled=joined.result["doubled"], seen_again=joined.seen_again))
    rows.append(_row(m, "survives", "broken_message", "One message is not valid", f"lost {broken_run.never_counted}, counted twice {broken_run.counted_again}", "transactions", command=play + " --drill a-broken-message --replay-fixed", note=f"The message went to the dead-letter queue with its reason ({broken_run.set_aside} set aside), and the partition went on. The fixed payment was sent again by hand ({broken_run.replayed}) and counted once. Before the fix: 1 never counted.", lost=broken_run.never_counted, doubled=broken_run.counted_again, set_aside=broken_run.set_aside))
    if not quick:
        store, broker = stop_the_store.run(4), stop_the_broker.run(4)
        rows.append(_row(m, "survives", "stop_store", "Stop the store", f"lost {store['lost']}, counted twice {store['doubled']}", "transactions", command="uv run python -m drills.stop_the_store --milestone 4", note=f"Postgres was down for {store['down_seconds']} seconds, on real time. The readers waited and tried again. Started again by hand: {store['reader_restarts']}. This drill plays the 1,561 without the payment sent twice.", lost=store["lost"], doubled=store["doubled"]))
        rows.append(_row(m, "survives", "stop_broker", "Stop the broker", f"lost {broker['lost']}, counted twice {broker['doubled']}", "transactions", command="uv run python -m drills.stop_the_broker --milestone 4", note=f"The container of broker 2 was stopped for {broker['down_seconds']} seconds, on real time. Broker 1 has a copy of every partition. Both run on one laptop: no disk was broken.", lost=broker["lost"], doubled=broker["doubled"]))

    size = measure.sizes()
    rows.append(_row(m, "cost", "message_bytes", "One message, on average", size["avro_bytes"], "bytes", command="uv run python -m scorecard measure --milestone 4", note=f"In Avro, with the schema id in front. The same message in JSON, as milestones 1 to 3 sent it: {size['json_bytes']} bytes. Avro carries no field names.", json_bytes=size["json_bytes"]))
    cost = measure.cost()
    command = "uv run python -m scorecard measure --milestone 4"
    parts = ", ".join(f"{name.replace('marigold-', '')} {mb} MB" for name, mb in cost["container_memory_mb"].items())
    rows.append(_row(m, "cost", "containers", "Containers", cost["containers"], "containers", command=command, note="Milestone 3's four, and the schema registry."))
    rows.append(_row(m, "cost", "memory", "Memory", cost["memory_mb"], "MB", command=command, note=f"{parts}. And three readers of {cost['reader_memory_mb']:.0f} MB each."))
    rows.append(_row(m, "cost", "disk", "Disk, for the 90 minutes", cost["topic_kb_on_both_brokers"] + cost["tables_kb"], "kB", command=command, note=f"The topic is {cost['topic_kb_on_both_brokers']} kB, on both brokers together. The three tables are {cost['tables_kb']} kB: one row per transaction id is new."))
    monthly = round(SMALL_SERVERS["dollars_per_hour"] * SMALL_SERVERS["hours_per_month"], 2)
    rows.append(_row(m, "cost", "cloud", "In a cloud, per month", monthly, "US dollars", kind="estimate", note=f"The same servers as milestone 3: the registry is small, and runs beside the store. {SMALL_SERVERS['what']}: {SMALL_SERVERS['dollars_per_hour']:.4f} dollars an hour x {SMALL_SERVERS['hours_per_month']} hours. {SMALL_SERVERS['note']}", link=SMALL_SERVERS["link"], date=SMALL_SERVERS["date"]))

    effort = measure.effort()
    rows.append(_row(m, "effort", "moving_parts", "Moving parts", effort["moving_parts"], "parts", command=command, note=", ".join(effort["the_parts"]).capitalize() + "."))
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments, docstrings and empty lines are left out; SQL in a string counts."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows


SPARK_SERVERS = {
    "what": "Three small cloud servers (AWS EC2 t4g.small: two brokers, and one for the store, the board and the registry) and one larger (t4g.large, 8 GiB, for Spark), running all month",
    "dollars_per_hour": 3 * 0.0168 + 0.0672,
    "hours_per_month": 730,
    "link": "https://instances.vantage.sh/aws/ec2/t4g.large",
    "date": "2026-11-29",
    "note": "The prices are from a third-party page that lists AWS prices: 0.0168 dollars an hour for t4g.small and 0.0672 for t4g.large. "
    "The page does not name the region. Disks, network and the object store are not in the sum: the checkpoints are a few megabytes. "
    "A real Spark job runs on a cluster of several machines.",
}


def spark_quiet_partition_row(code, quiet, space: str) -> dict:
    """Milestone 5's quiet partition: its own function, so it can be measured again alone."""
    play = "uv run python -m marigold_pipeline play"
    quiet_partition = code.play(where=space, drill="a-quiet-partition")
    dropped = quiet_partition.result["lost"] - quiet.result["lost"]
    return _row(5, "correct", "quiet_partition", "Partition 0 gets nothing for ten minutes, then all at once: dropped", dropped, "transactions", command=play + " --drill a-quiet-partition",
                note=f"{len(quiet_partition.held)} messages were held back: every message whose wallet's key hashes to partition 0, from 12:40 to 12:50. A Spark query keeps one watermark across all the partitions it reads, and the other partitions moved it on: those older than it when they arrived were dropped. Planted case 12.", held=len(quiet_partition.held))  # fmt: skip


def measure_milestone_5(quick: bool = False) -> list[dict]:
    """Every row of milestone 5. It needs: docker compose --profile m5 up -d"""
    code = milestones.load(5)
    measure = milestones.load(5, "marigold_pipeline.measure")
    m, rows, space = 5, [], "m5_scorecard"
    play = "uv run python -m marigold_pipeline play"

    quiet = code.play(where=space)
    aside = sum(quiet.set_aside.values())
    notes = {
        "lost": f"Every one explained. {quiet.result['lost'] - aside} payments forty minutes late (planted case 11) were past the watermark, and dropped in silence. "
        f"The {aside} messages of the phone whose clock is two hours ahead (planted case 13) were set aside by the clock rule.",
        "doubled": "The payment the app sends twice was dropped by the job itself, in its state: no id is asked of the store.",
        "wrong_minute": "Every payment in the minute it happened: event time. The phone four minutes offline (planted case 10) is in its own minutes.",
    }
    for name, label in (("lost", "Lost"), ("doubled", "Counted twice"), ("wrong_minute", "Wrong minute")):
        rows.append(_row(m, "correct", name, label, quiet.result[name], "transactions", command=play, note=notes[name]))
    naive = code.play(where=space, guard_clock=False)
    jump = dict(naive.watermarks).get("12:10") or ""
    rows.append(_row(m, "correct", "wrong_clock", "One phone's clock two hours ahead, with no clock rule: lost", naive.result["lost"], "transactions", command=play + " --naive-clock",
                     note=f"At 12:10 on the stream's clock the watermark jumped to {jump[11:16]}: the phone's 14:10, less five minutes. Every honest payment after it was late, and dropped. With the rule: {aside} set aside, the rest counted."))  # fmt: skip
    rows.append(spark_quiet_partition_row(code, quiet, space))

    fresh = measure.freshness(speed=20.0 if quick else 1.0)
    command = "uv run python -m drills.freshness --milestone 5"
    where = f"Minutes {fresh['from']} to {fresh['to']} of the stream, played at real speed: {fresh['transactions']} transactions, in {fresh['batches']} micro-batches."
    rows.append(_row(m, "fresh", "middle", "The middle value", fresh["middle_seconds"], "seconds", command=command, note=where + f" A batch every {fresh['trigger']}."))
    rows.append(_row(m, "fresh", "slowest_1_in_100", "The slowest 1 in 100", fresh["slowest_1_in_100_seconds"], "seconds", command=command, note="A phone that was offline."))

    load = measure.load(rates=(500, 2000), seconds=3.0) if quick else measure.load()
    backlog = measure.drain(6000 if quick else 30000)
    command = "uv run python -m drills.load --milestone 5"
    steps = ", ".join(str(s["asked_per_second"]) for s in load["steps"])
    rows.append(_row(m, "fast", "holds", "Keeps up at", load["holds_per_second"], "transactions per second", command=command,
                     note=f"One Spark job, three workers, a batch every {load['trigger']}. It keeps up if it has read everything within five seconds of the sender stopping. The steps were {steps}."))  # fmt: skip
    fastest = load["steps"][-1]["asked_per_second"]
    behind_note = (f"It never fell behind: {fastest:,} a second was the fastest step tried. The sender is one Python program writing Avro." if load["falls_behind_at_per_second"] is None
                   else "The same steps and the same rule as milestone 4, with a batch every two seconds.")  # fmt: skip
    behind = load["falls_behind_at_per_second"] if load["falls_behind_at_per_second"] is not None else f"not reached: it kept up at {fastest:,}"
    rows.append(_row(m, "fast", "falls_behind_at", "Falls behind at", behind, "transactions per second", command=command, note=behind_note))
    rows.append(_row(m, "fast", "backlog", "With a backlog waiting, the job counts", backlog["per_second"], "transactions per second", command=command + " --drain",
                     note=f"{backlog['messages']:,} messages were in the topic before the job started. It needed {backlog['seconds']} seconds, from the start of its three queries. Spark itself was started first."))  # fmt: skip

    stopped = code.play(where=space, drill="stop-the-job")
    crashed = code.play(where=space, drill="crash-a-write")
    broken = code.play(where=space, drill="a-broken-message")
    rows.append(_row(m, "survives", "stop_job", "Stop the job at 12:20, start it again", f"lost {stopped.result['lost']}, counted twice {stopped.result['doubled']}", "transactions", command=play + " --drill stop-the-job",
                     note="A new job, with nothing in memory, carried on from its checkpoint in the object store: the offsets and the state.", lost=stopped.result["lost"], doubled=stopped.result["doubled"]))  # fmt: skip
    rows.append(_row(m, "survives", "crash_write", "A write crashes half way, the batch runs again", f"counted twice {crashed.result['doubled']}", "transactions", command=play + " --drill crash-a-write",
                     note="Half the batch's rows were written before the crash. The batch was not committed, so it ran again. Each write sets a row to its total, so the half written twice changed nothing.", lost=crashed.result["lost"], doubled=crashed.result["doubled"]))  # fmt: skip
    rows.append(_row(m, "survives", "broken_message", "One message is not valid", f"set aside {broken.set_aside.get('no known schema', 0)}", "messages", command=play + " --drill a-broken-message",
                     note="It has no schema at all: set aside in the dead-letter queue, with the reason. The job went on.", lost=broken.result["lost"], doubled=broken.result["doubled"]))  # fmt: skip
    if not quick:
        store, broker = stop_the_store.run(5), stop_the_broker.run(5)
        rows.append(_row(m, "survives", "stop_store", "Stop the store", f"lost {store['lost']}, counted twice {store['doubled']}", "transactions", command="uv run python -m drills.stop_the_store --milestone 5",
                         note=f"Postgres was down for {store['down_seconds']} seconds, on real time. A write failed, the job stopped, and was started again from its checkpoint: {store['job_restarts']} time(s). "
                         "Lost can be lower than on a quiet day: the backlog was read in one big batch, the watermark moved in one big step, and late payments it had not yet passed were counted.", lost=store["lost"], doubled=store["doubled"]))  # fmt: skip
        rows.append(_row(m, "survives", "stop_broker", "Stop the broker", f"lost {broker['lost']}, counted twice {broker['doubled']}", "transactions", command="uv run python -m drills.stop_the_broker --milestone 5",
                         note=f"The container of broker 2 was stopped for {broker['down_seconds']} seconds, on real time. Started again by hand: {broker['job_restarts']}.", lost=broker["lost"], doubled=broker["doubled"]))  # fmt: skip

    cost = measure.cost()
    command = "uv run python -m scorecard measure --milestone 5"
    parts = ", ".join(f"{name.replace('marigold-', '')} {mb} MB" for name, mb in cost["container_memory_mb"].items())
    rows.append(_row(m, "cost", "containers", "Containers", cost["containers"], "containers", command=command, note="Milestone 4's five, and the object store for the checkpoints. Spark runs on the laptop itself."))
    rows.append(_row(m, "cost", "memory", "Memory", cost["memory_mb"], "MB", command=command, note=f"{parts}. And Spark, one Java program: {cost['spark_memory_mb']:,} MB.", spark_mb=cost["spark_memory_mb"]))
    disk = cost["topic_kb_on_both_brokers"] + cost["tables_kb"] + cost["checkpoint_kb"]
    rows.append(_row(m, "cost", "disk", "Disk, for the 90 minutes", disk, "kB", command=command,
                     note=f"The topic is {cost['topic_kb_on_both_brokers']} kB on both brokers together. The two tables are {cost['tables_kb']} kB: no table of ids any more. The checkpoints are {cost['checkpoint_kb']} kB in {cost['checkpoint_files']} files.", checkpoint_kb=cost["checkpoint_kb"]))  # fmt: skip
    monthly = round(SPARK_SERVERS["dollars_per_hour"] * SPARK_SERVERS["hours_per_month"], 2)
    rows.append(_row(m, "cost", "cloud", "In a cloud, per month", monthly, "US dollars", kind="estimate", note=f"{SPARK_SERVERS['what']}: {SPARK_SERVERS['dollars_per_hour']:.4f} dollars an hour x {SPARK_SERVERS['hours_per_month']} hours. {SPARK_SERVERS['note']}", link=SPARK_SERVERS["link"], date=SPARK_SERVERS["date"]))

    effort = measure.effort()
    rows.append(_row(m, "effort", "moving_parts", "Moving parts", effort["moving_parts"], "parts", command=command, note=", ".join(effort["the_parts"]).capitalize() + "."))
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments, docstrings and empty lines are left out; SQL in a string counts."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows


FLINK_SERVERS = {
    "what": "Three small cloud servers (AWS EC2 t4g.small: two brokers, and one for the store, the board and the registry) and two larger (t4g.large, 8 GiB: a Flink JobManager and a TaskManager), running all month",
    "dollars_per_hour": 3 * 0.0168 + 2 * 0.0672,
    "hours_per_month": 730,
    "link": "https://instances.vantage.sh/aws/ec2/t4g.large",
    "date": "2026-11-29",
    "note": "The prices are from a third-party page that lists AWS prices: 0.0168 dollars an hour for t4g.small and 0.0672 for t4g.large. "
    "The page does not name the region. Disks, network and the object store are not in the sum. A real Flink cluster has more TaskManagers, and a JobManager standby.",
}


def flink_cost_rows(m: int, cost: dict, command: str) -> list[dict]:
    """Milestone 6's containers, memory and disk, from measure.cost(): its own function, so it can be measured again alone."""
    rows = []
    parts = ", ".join(f"{name.replace('marigold-', '')} {mb} MB" for name, mb in cost["container_memory_mb"].items())
    rows.append(_row(m, "cost", "containers", "Containers", cost["containers"], "containers", command=command, note="Milestone 5's six, and the Flink JobManager and TaskManager. Spark is gone."))
    rows.append(_row(m, "cost", "memory", "Memory", cost["memory_mb"], "MB", command=command, note=f"{parts}.", flink_mb=cost["container_memory_mb"].get("marigold-flink-jm", 0) + cost["container_memory_mb"].get("marigold-flink-tm", 0)))
    disk = cost["topic_kb_on_both_brokers"] + cost["tables_kb"] + cost["checkpoint_kb"]
    rows.append(_row(m, "cost", "disk", "Disk, for the 90 minutes", disk, "kB", command=command,
                     note=f"The topic is {cost['topic_kb_on_both_brokers']} kB on both brokers together. The tables are {cost['tables_kb']} kB. The newest checkpoint was {cost['checkpoint_kb']} kB, as Flink reported it while the job ran; {cost['checkpoints_completed']} were completed, every five seconds. A cancelled job's checkpoints are deleted.", checkpoint_kb=cost["checkpoint_kb"]))  # fmt: skip
    return rows


def measure_milestone_6(quick: bool = False) -> list[dict]:
    """Every row of milestone 6. It needs: docker compose --profile m6 up -d"""
    code = milestones.load(6)
    measure = milestones.load(6, "marigold_pipeline.measure")
    m, rows, space = 6, [], "m6_scorecard"
    play = "uv run python -m marigold_pipeline play"

    quiet = code.play(where=space)
    late = sorted(r["transaction_id"] for r in quiet.late)
    corrected = sorted(r["transaction_id"] for r in quiet.corrected)
    notes = {
        "lost": f"Nothing dropped. The {len(late)} payments that arrived later than the watermark ({', '.join(late)}) were kept: added to their own minute, and written to a side output. "
        f"The {len(corrected)} events of the phone whose clock is two hours ahead ({', '.join(corrected)}) were counted at the time they were sent.",
        "doubled": "The payment the app sends twice was dropped in its wallet's state.",
        "wrong_minute": "Every payment in the minute it happened, the late ones too.",
    }
    for name, label in (("lost", "Lost"), ("doubled", "Counted twice"), ("wrong_minute", "Wrong minute")):
        rows.append(_row(m, "correct", name, label, quiet.result[name], "transactions", command=play, note=notes[name], late=late, corrected=corrected, checkpoints=quiet.checkpoints.get("completed", 0)))
    naive = code.play(where=space, trust_clock=True)
    rows.append(_row(m, "correct", "wrong_clock", "One phone's clock two hours ahead, with no clock rule: lost", naive.result["lost"], "transactions", command=play + " --trust-clock",
                     note=f"A watermark per partition: the phone moved its own partition's watermark two hours ahead, and the job's watermark is the lowest of the three. Nothing was lost. Its one payment was counted in its phone's minute: wrong minute {naive.result['wrong_minute']}.", wrong_minute=naive.result["wrong_minute"]))  # fmt: skip
    idle = code.play(where=space, drill="a-quiet-partition")
    still = code.play(where=space, drill="a-quiet-partition", idle=False)
    rows.append(_row(m, "correct", "quiet_partition", "Partition 0 gets nothing for ten minutes, then all at once: lost", idle.result["lost"], "transactions", command=play + " --drill a-quiet-partition",
                     note=f"{len(idle.held)} messages were held back. After five minutes the partition was idle, and the others moved the watermark on: {idle.closed_while_quiet} minutes closed meanwhile. When it woke, {len(idle.late) - len(late)} of its messages were late: kept, and counted. "
                     f"With no idleness (--no-idle), the watermark waited for it: {still.closed_while_quiet} minutes closed meanwhile, lost {still.result['lost']}.",
                     held=len(idle.held), late=len(idle.late) - len(late), closed_idle=idle.closed_while_quiet, closed_no_idle=still.closed_while_quiet))  # fmt: skip
    held = code.play(where=space, drill="a-payment-before-its-top-up")
    loose = code.play(where=space, drill="a-payment-before-its-top-up", hold=False)
    rows.append(_row(m, "correct", "order", "A payment sent before its top-up: wallets seen below zero", len(held.below_zero), "wallets", command=play + " --drill a-payment-before-its-top-up",
                     note=f"W090's payment of 12:12:04 was held in the wallet's state, with a timer, until its top-up of 12:12:03 came. With no hold (--no-hold): {len(loose.below_zero)} wallet below zero, " + ", ".join(f"{w} at {c / 100:,.2f} dollars" for w, c in loose.below_zero.items()) + ".",
                     no_hold=len(loose.below_zero), no_hold_wallets=loose.below_zero))  # fmt: skip

    fresh = measure.freshness(speed=20.0 if quick else 1.0)
    command = "uv run python -m drills.freshness --milestone 6"
    rows.append(_row(m, "fresh", "middle", "The middle value", fresh["middle_seconds"], "seconds", command=command, note=f"Minutes {fresh['from']} to {fresh['to']} of the stream, played at real speed: {fresh['transactions']} payments, after the morning was sent first so the wallets have their balances. One event at a time."))
    rows.append(_row(m, "fresh", "slowest_1_in_100", "The slowest 1 in 100", fresh["slowest_1_in_100_seconds"], "seconds", command=command, note="A phone that was offline."))

    load = measure.load(rates=(250, 500), seconds=3.0) if quick else measure.load()
    backlog = measure.drain(3000 if quick else 30000)
    command = "uv run python -m drills.load --milestone 6"
    steps = ", ".join(str(s["asked_per_second"]) for s in load["steps"])
    rows.append(_row(m, "fast", "holds", "Keeps up at", load["holds_per_second"], "transactions per second", command=command,
                     note=f"One Flink job, three task slots, Python functions handed one record at a time, each written to Postgres on its own. It keeps up if it has counted everything within five seconds of the sender stopping. The steps were {steps}."))  # fmt: skip
    fastest = load["steps"][-1]["asked_per_second"]
    behind = load["falls_behind_at_per_second"] if load["falls_behind_at_per_second"] is not None else f"not reached: it kept up at {fastest:,}"
    rows.append(_row(m, "fast", "falls_behind_at", "Falls behind at", behind, "transactions per second", command=command, note="The same rule as milestone 5."))
    rows.append(_row(m, "fast", "backlog", "With a backlog waiting, the job counts", backlog["per_second"], "transactions per second", command=command + " --drain",
                     note=f"{backlog['messages']:,} messages were in the topic before the job started. It needed {backlog['seconds']} seconds from the moment all its tasks ran: two writes to the store for every payment, one at a time."))  # fmt: skip

    saved = code.play(where=space, drill="stop-with-a-savepoint")
    killed = code.play(where=space, drill="kill-the-taskmanager")
    broken = code.play(where=space, drill="a-broken-message")
    rows.append(_row(m, "survives", "savepoint", "Stop with a savepoint at 12:20, start a new job from it", f"lost {saved.result['lost']}, counted twice {saved.result['doubled']}", "transactions", command=play + " --drill stop-with-a-savepoint",
                     note="As for a new version of the code: the savepoint holds every operator's state and every source's offsets, in the object store.", lost=saved.result["lost"], doubled=saved.result["doubled"]))  # fmt: skip
    rows.append(_row(m, "survives", "kill_taskmanager", "Kill the TaskManager at 12:20", f"lost {killed.result['lost']}, counted twice {killed.result['doubled']}", "transactions", command=play + " --drill kill-the-taskmanager",
                     note=f"Flink restarted the job by itself ({killed.restarts} restart) from its last checkpoint, and read again what came after it. Each write sets a total, so nothing was counted twice.", lost=killed.result["lost"], doubled=killed.result["doubled"], restarts=killed.restarts))  # fmt: skip
    rows.append(_row(m, "survives", "broken_message", "One message is not valid", f"set aside {broken.set_aside}", "messages", command=play + " --drill a-broken-message",
                     note="It has no schema at all: set aside in the dead-letter queue, with the reason. The job went on.", lost=broken.result["lost"], doubled=broken.result["doubled"]))  # fmt: skip
    if not quick:
        store, broker = stop_the_store.run(6), stop_the_broker.run(6)
        rows.append(_row(m, "survives", "stop_store", "Stop the store", f"lost {store['lost']}, counted twice {store['doubled']}", "transactions", command="uv run python -m drills.stop_the_store --milestone 6",
                         note=f"Postgres was down for {store['down_seconds']} seconds, on real time. Each write waited and tried again. Restarts: {store['job_restarts']}.", lost=store["lost"], doubled=store["doubled"]))  # fmt: skip
        rows.append(_row(m, "survives", "stop_broker", "Stop the broker", f"lost {broker['lost']}, counted twice {broker['doubled']}", "transactions", command="uv run python -m drills.stop_the_broker --milestone 6",
                         note=f"The container of broker 2 was stopped for {broker['down_seconds']} seconds, on real time. Restarts: {broker['job_restarts']}.", lost=broker["lost"], doubled=broker["doubled"]))  # fmt: skip

    command = "uv run python -m scorecard measure --milestone 6"
    rows += flink_cost_rows(m, measure.cost(), command)
    monthly = round(FLINK_SERVERS["dollars_per_hour"] * FLINK_SERVERS["hours_per_month"], 2)
    rows.append(_row(m, "cost", "cloud", "In a cloud, per month", monthly, "US dollars", kind="estimate", note=f"{FLINK_SERVERS['what']}: {FLINK_SERVERS['dollars_per_hour']:.4f} dollars an hour x {FLINK_SERVERS['hours_per_month']} hours. {FLINK_SERVERS['note']}", link=FLINK_SERVERS["link"], date=FLINK_SERVERS["date"]))

    effort = measure.effort()
    rows.append(_row(m, "effort", "moving_parts", "Moving parts", effort["moving_parts"], "parts", command=command, note=", ".join(effort["the_parts"]).capitalize() + "."))
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments, docstrings and empty lines are left out; SQL in a string counts."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows


LIVE_SERVERS = {
    "what": "Three small cloud servers (AWS EC2 t4g.small: two brokers, and one for the store, the board and the registry) and three larger (t4g.large, 8 GiB: a Flink JobManager, a TaskManager, and ClickHouse), running all month",
    "dollars_per_hour": 3 * 0.0168 + 3 * 0.0672,
    "hours_per_month": 730,
    "link": "https://instances.vantage.sh/aws/ec2/t4g.large",
    "date": "2026-11-29",
    "note": "The prices are from a third-party page that lists AWS prices: 0.0168 dollars an hour for t4g.small and 0.0672 for t4g.large. "
    "The page does not name the region. Disks, network and the object store are not in the sum.",
}


def measure_milestone_7(quick: bool = False) -> list[dict]:
    """Every row of milestone 7. It needs: docker compose --profile m7 up -d"""
    code = milestones.load(7)
    measure = milestones.load(7, "marigold_pipeline.measure")
    alerts = milestones.load(7, "marigold_pipeline.alerts")
    batch = milestones.load(7, "marigold_pipeline.batch_total")
    m, rows, space = 7, [], "m7_scorecard"
    play = "uv run python -m marigold_pipeline play"

    quiet = code.play(where=space)
    raised = alerts.against_key(quiet.alerts)
    for name, label in (("lost", "Lost"), ("doubled", "Counted twice"), ("wrong_minute", "Wrong minute")):
        rows.append(_row(m, "correct", name, label, quiet.result[name], "transactions", command=play,
                         note=f"In Postgres, and in the serving store ClickHouse: lost {quiet.served['lost']}, counted twice {quiet.served['doubled']}, wrong minute {quiet.served['wrong_minute']}.",
                         served=quiet.served[name]))  # fmt: skip
    rows.append(_row(m, "correct", "spend_alerts", "Spend alerts raised", len(raised["made"]), "alerts", command=play,
                     note=f"{raised['text'].splitlines()[0]} " + " ".join(line.strip() for line in raised["text"].splitlines()[1:]) + " W059, just under the limit, raised " + (str(len([a for a in quiet.alerts if a["wallet_id"] == "W059"])) if any(a["wallet_id"] == "W059" for a in quiet.alerts) else "none") + ".",
                     equal=raised["equal"], raised_at_ms=[a["raised_at_ms"] for a in quiet.alerts]))  # fmt: skip
    found = batch.run(milestones.load(7, "marigold_pipeline.config").Space(space))
    rows.append(_row(m, "correct", "batch_total", "The nightly batch total, against the answer key", f"lost {found['against_key']['lost']}, counted twice {found['against_key']['doubled']}", "transactions",
                     command="uv run python -m marigold_pipeline batch", note=f"The whole log, read again in {found['seconds']} seconds and added up with its own code. Against the stream: {len(found['wallets_differ_from_stream'])} wallets differ.",
                     seconds=found["seconds"], equal=found["against_key"]["equal"]))  # fmt: skip

    serve = measure.serve(64 if quick else 640)
    command = "uv run python -m scorecard measure --milestone 7"
    rows.append(_row(m, "fresh", "serve_raw", "Money per category in one minute, from the raw events (Postgres)", serve["postgres_raw_ms"], "milliseconds", command=command,
                     note=f"{serve['raw_rows']:,} raw events, the stream copied one day per copy. The same question on ClickHouse: {serve['clickhouse_raw_ms']} ms.", clickhouse=serve["clickhouse_raw_ms"], raw_rows=serve["raw_rows"]))  # fmt: skip
    rows.append(_row(m, "fresh", "serve_added", "The same, from the pre-added table (Postgres)", serve["postgres_added_ms"], "milliseconds", command=command,
                     note=f"{serve['added_rows']} rows, written by the job. On ClickHouse, the serving store: {serve['clickhouse_added_ms']} ms. The middle of 21 asks.", clickhouse=serve["clickhouse_added_ms"], added_rows=serve["added_rows"]))  # fmt: skip
    fresh = measure.freshness(speed=20.0 if quick else 1.0)
    rows.append(_row(m, "fresh", "middle", "The middle value", fresh["middle_seconds"], "seconds", command="uv run python -m drills.freshness --milestone 7",
                     note=f"Minutes {fresh['from']} to {fresh['to']} of the stream, played at real speed: {fresh['transactions']} payments. Each is now written to two stores."))  # fmt: skip
    rows.append(_row(m, "fresh", "slowest_1_in_100", "The slowest 1 in 100", fresh["slowest_1_in_100_seconds"], "seconds", command="uv run python -m drills.freshness --milestone 7", note="A phone that was offline."))

    sale = measure.sale_day()
    run = sale["run"]
    busiest = max(run.busiest.values()) if run.busiest else 0
    worst = max((s[3] or 0) for s in run.samples) if run.samples else None
    quiet_share = round(100 * max(quiet.busiest.values()) / sum(quiet.busiest.values())) if quiet.busiest else 0
    peak_lag = max((s[1] or 0) for s in run.samples) if run.samples else None
    peak_stale = max((s[2] or 0) for s in run.samples) if run.samples else None
    hot = sorted({minute[-5:] for minute in run.sale["minutes"].values()})
    hot_work = run.hot_work  # each hot key's payments, of its minute's: from the store
    share = round(100 * busiest / sum(run.busiest.values())) if run.busiest else 0
    rule = milestones.load(7, "marigold_pipeline.config").BEHIND_ALERT_SECONDS
    HOT = milestones.load(7, "marigold_pipeline.config").HOT_MERCHANT  # noqa: N806
    if sale["alert_fired"]:
        heard = "The alert fired, and cleared while the run was live." if sale["cleared"] else "The alert fired, and had not cleared when the run ended."
    elif worst is not None and worst > rule:
        heard = f"The alert did not fire, though the job was past its {rule} seconds."
    else:
        heard = f"The alert stayed quiet: the job never fell {rule} seconds of the stream behind."
    rows.append(_row(m, "fast", "sale_day", "Sale day: ten times the traffic, one hot merchant", f"lost {run.result['lost']}, counted twice {run.result['doubled']}", "transactions", command=play + " --drill sale-day",
                     note=f"{len(run.sale['ids']):,} extra payments from 12:50 to 12:52, all at {HOT[0]}. The hot keys are {' and '.join(hot)}, {HOT[1]}: one minute and category each, each on one copy of money per minute. "
                     + " ".join(f"In {w['minute']}, {w['key']} of the minute's {w['minute_payments']} payments were that one key, on one copy." for w in hot_work)
                     + f" Over the whole day the busiest copy took {busiest:,} of {sum(run.busiest.values()):,} records, {share}%; on a quiet day {quiet_share}%. "
                     f"At the worst moment the job was {worst:.0f} seconds of the stream behind. " + heard,
                     busiest=busiest, records=sum(run.busiest.values()), share=share, quiet_share=quiet_share, quiet_busiest=dict(quiet.busiest), hot_keys=hot, hot_work=hot_work, most_behind=worst, peak_lag=peak_lag, peak_stale_seconds=peak_stale,
                     alert_fired=sale["alert_fired"], alert_cleared=sale["cleared"]))  # fmt: skip
    if run.sale_alerts:
        rows[-1]["note"] += f" The sale's made-up wallets, each paying again and again, raised {len(run.sale_alerts)} spend alerts of their own."
    behind = measure.falls_behind()
    BEHIND_RULE = milestones.load(7, "marigold_pipeline.config").BEHIND_ALERT_SECONDS  # noqa: N806
    late = behind["run"]
    worst = max((s[3] or 0) for s in late.samples) if late.samples else None
    fired = f"Grafana fired the alert {behind['fired_at_seconds'][0]} seconds into the run" if behind["alert_fired"] else "Grafana did not fire the alert"
    cleared = (f", and it cleared {behind['cleared_at_seconds'][0]} seconds in, while the monitor still wrote, once the job, started from its savepoint, had caught up" if behind["cleared"] else ", and it had not cleared when the run ended") if behind["alert_fired"] else ""
    stale = f" The freshness alert fired too, {behind['stale_fired_at_seconds'][0]} seconds in: nothing new was written while the job was stopped." if behind["stale_fired_at_seconds"] else ""
    rows.append(_row(m, "survives", "falls_behind", "The job stopped twenty seconds while the phones send: the alert", ("fired, then cleared" if behind["alert_fired"] and behind["cleared"] else "fired, not cleared" if behind["alert_fired"] else "did not fire"), "", command=play + " --drill the-job-falls-behind",
                     note=f"At the worst moment it was {worst:.0f} seconds of the stream behind; the rule is {BEHIND_RULE} seconds. {fired}{cleared}.{stale} Lost {late.result['lost']}, counted twice {late.result['doubled']}.",
                     alert_fired=behind["alert_fired"], alert_cleared=behind["cleared"], stale_fired=bool(behind["stale_fired_at_seconds"]), most_behind=worst, lost=late.result["lost"], doubled=late.result["doubled"]))  # fmt: skip
    grown = code.play(where=space, drill="add-partitions")
    rows.append(_row(m, "fast", "add_partitions", "Three partitions become six, while it runs: wallets moved", len(grown.moved), "wallets", command=play + " --drill add-partitions",
                     note=f"A wallet's next messages went to a new partition: its order is kept within each partition only. Lost {grown.result['lost']}, counted twice {grown.result['doubled']}.", lost=grown.result["lost"], doubled=grown.result["doubled"]))  # fmt: skip
    backlog = measure.drain(3000 if quick else 30000)
    rows.append(_row(m, "fast", "backlog", "With a backlog waiting, the job counts", backlog["per_second"], "transactions per second", command="uv run python -m drills.load --milestone 7 --drain",
                     note=f"{backlog['messages']:,} messages were in the topic before the job started. It needed {backlog['seconds']} seconds: each payment is now written to Postgres and to ClickHouse."))  # fmt: skip

    bug = code.play(where=space, drill="a-bug-that-doubles-refunds")
    wrong = bug.result["wallet_balance"]["differ"]
    after = bug.repair["result"]["wallet_balance"]["differ"]
    both = bug.repair["result"]["equal"] and bug.repair["served"]["equal"]
    rows.append(_row(m, "survives", "refund_bug", "Our own bug doubles refunds; replay the log through the fix", f"wrong wallets {wrong}, then {after}", "wallets", command=play + " --drill a-bug-that-doubles-refunds",
                     note=f"With the bug, {wrong} wallets were wrong, and the nightly batch total, with its own code, differed from the stream in {bug.repair['batch_differs'][0]}. Both stores were emptied, and the fixed job read the whole log again: {bug.repair['seconds']} seconds from its start to its last total; each write set a total. After it: lost {bug.repair['result']['lost']}, counted twice {bug.repair['result']['doubled']}; "
                     f"equal to the answer key in Postgres: {bug.repair['result']['equal']}, in ClickHouse: {bug.repair['served']['equal']}; the batch total differs in {bug.repair['batch_differs'][1]}.",
                     wrong_before=wrong, wrong_after=after, seconds=bug.repair["seconds"], equal_after=both, batch_differs=list(bug.repair["batch_differs"])))  # fmt: skip
    killed = code.play(where=space, drill="kill-the-taskmanager")
    rows.append(_row(m, "survives", "kill_taskmanager", "Kill the TaskManager at 12:20", f"lost {killed.result['lost']}, counted twice {killed.result['doubled']}", "transactions", command=play + " --drill kill-the-taskmanager",
                     note=f"Restored from its last checkpoint ({killed.restarts} restart). The serving store too: lost {killed.served['lost']}, counted twice {killed.served['doubled']}.", lost=killed.result["lost"], doubled=killed.result["doubled"]))  # fmt: skip

    cost = measure.cost()
    parts = ", ".join(f"{name.replace('marigold-', '')} {mb} MB" for name, mb in cost["container_memory_mb"].items())
    rows.append(_row(m, "cost", "containers", "Containers", cost["containers"], "containers", command=command, note="Milestone 6's eight, and ClickHouse."))
    rows.append(_row(m, "cost", "memory", "Memory", cost["memory_mb"], "MB", command=command, note=f"{parts}."))
    disk = cost["topic_kb_on_both_brokers"] + cost["tables_kb"] + cost["checkpoint_kb"] + cost["clickhouse_kb"]
    rows.append(_row(m, "cost", "disk", "Disk, for the 90 minutes", disk, "kB", command=command, note=f"The topic is {cost['topic_kb_on_both_brokers']} kB, the Postgres tables {cost['tables_kb']} kB, the ClickHouse tables {cost['clickhouse_kb']} kB, the newest checkpoint {cost['checkpoint_kb']} kB, as Flink reported it while the job ran.", clickhouse_kb=cost["clickhouse_kb"]))
    monthly = round(LIVE_SERVERS["dollars_per_hour"] * LIVE_SERVERS["hours_per_month"], 2)
    rows.append(_row(m, "cost", "cloud", "In a cloud, per month", monthly, "US dollars", kind="estimate", note=f"{LIVE_SERVERS['what']}: {LIVE_SERVERS['dollars_per_hour']:.4f} dollars an hour x {LIVE_SERVERS['hours_per_month']} hours. {LIVE_SERVERS['note']}", link=LIVE_SERVERS["link"], date=LIVE_SERVERS["date"]))

    effort = measure.effort()
    rows.append(_row(m, "effort", "moving_parts", "Moving parts", effort["moving_parts"], "parts", command=command, note=", ".join(effort["the_parts"]).capitalize() + "."))
    rows.append(_row(m, "effort", "lines", "Lines of our own code", effort["lines_of_our_own_code"], "lines", command=command, note="Counted in " + ", ".join(effort["files_counted"]) + ". Comments, docstrings and empty lines are left out; SQL in a string counts."))
    rows.append(_row(m, "effort", "on_call", "Things on-call must check", effort["on_call_checks"], "checks", command=command, note=" ".join(effort["the_checks"])))
    return rows


MEASURERS = {1: measure_milestone_1, 2: measure_milestone_2, 3: measure_milestone_3, 4: measure_milestone_4, 5: measure_milestone_5, 6: measure_milestone_6, 7: measure_milestone_7}

SUMMARY = {
    7: {
        "better": "Watched: a monitor, a health board and two alerts that fire when the job falls behind or the board goes stale, and clear when it catches up. A serving store that scans the raw events far faster than Postgres. A sale day and partitions added while it runs, with nothing lost. Our own bug repaired by replaying the log, proved in both stores, and a nightly batch total as a second check.",
        "worse": "One more container, every payment written to two stores, and a monitor and two alert rules to keep. The most to run of the seven.",
        "still_wrong": "Nothing, within this project. A warehouse and its models, and data quality gates on the batch side, belong to other projects, named in the README.",
    },
    6: {
        "better": "Nothing lost on a quiet day: late payments are kept and their minute corrected, a wrong clock is counted at the time it was sent, a quiet partition loses nothing. One event at a time. A payment before its top-up waits for it.",
        "worse": "Two more containers, and the hardest tool of the project to run. Python functions written one record at a time count a backlog far slower than Spark's batches.",
        "still_wrong": "It has only run on one laptop, on a quiet day and its drills. Nobody is told when it falls behind, and nobody has seen ten times the traffic.",
    },
    5: {
        "better": "Every payment that is counted is in the minute it happened. Repeats are dropped in the job's state: no call to the store per transaction. A checkpoint in object storage lets any machine carry on.",
        "worse": "A number is a micro-batch old. Spark is a large Java program, and the checkpoints need an object store. What is later than the watermark is dropped in silence.",
        "still_wrong": "A payment later than the watermark is dropped, and nobody is told. A partition that falls behind loses its late messages. A phone with a wrong clock is set aside, not counted.",
    },
    4: {
        "better": "A change of shape is decided before it ships: the new field is accepted, the rename is refused, and amounts in cents are caught by the data contract. Nothing wrong reaches the dashboard.",
        "worse": "One more container. A release needs an order: the readers first. And the contract must be read and kept by two teams.",
        "still_wrong": "We add up by the minute a message arrives, so a phone that was offline puts its money in the wrong minute. And every check is one call to Postgres per transaction.",
    },
    3: {
        "better": "Every transaction counted once: after a crash, a rebalance, a store that is down, and the payment the app sends twice. A broken message is set aside, and the partition goes on.",
        "worse": "A reader is slower: each transaction is one more insert, and the scorecard says how much. More code, and a dead-letter queue that a person must read.",
        "still_wrong": "The app team adds a field and renames another. Our reader breaks, or worse, reads empty values and carries on.",
    },
    2: {
        "better": "The log is on two brokers. Three readers share the work, and one wallet stays in order. Any other team can read the same log from its own place.",
        "worse": "Four containers and well over a gigabyte of memory, where there were none. A crash now counts up to 50 transactions twice, where it was 1: the price of committing less often.",
        "still_wrong": "After any restart some transactions are counted twice. And one broken message stops its partition for ever.",
    },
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
        "milestones": milestones(),
        "measured": {**card.get("measured", {}), str(milestone): {"on": machine(), "date": date.today().isoformat()}},
        "rows": sorted(rows, key=lambda r: r["milestone"]),
    }
    JSON_FILE.write_text(json.dumps(card, indent=1) + "\n")
    return card


def milestones() -> list[dict]:
    """Each milestone, with what got better, what got worse and what is still wrong: words kept in this file."""
    return [{**ms, "built": ms["milestone"] in MEASURERS, **SUMMARY.get(ms["milestone"], {})} for ms in MILESTONES]


def refresh_words() -> bool:
    """Put this file's words into scorecard.json without measuring again. True if anything changed."""
    card = load_json()
    if card.get("milestones") == milestones():
        return False
    card["milestones"] = milestones()
    JSON_FILE.write_text(json.dumps(card, indent=1) + "\n")
    return True


def page_data() -> dict:
    return json.loads(MARKER.search(PAGE.read_text(encoding="utf-8")).group(2))


def write_page() -> None:
    html = PAGE.read_text(encoding="utf-8")
    block = "\n" + json.dumps(load_json(), indent=1) + "\n"
    PAGE.write_text(MARKER.sub(lambda m: m.group(1) + block + m.group(3), html, count=1), encoding="utf-8")
