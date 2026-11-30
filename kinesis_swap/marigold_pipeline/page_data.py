"""Build the data of kafka_and_kinesis.html, from what was measured and what the documentation says.

Three sources, and nothing typed by hand:
- results.json: every run on Kinesis, measured on this laptop by `uv run python -m marigold_pipeline measure`
  (the engines by `engines spark` and `engines flink`);
- scorecard/scorecard.json: the same drills on Kafka, as milestones 2, 3, 5 and 6 measured them;
- facts.py: the words, the limits and the prices, each with the page of the documentation it comes from.

    uv run python -m marigold_pipeline page           # write the page's data block
    uv run python -m marigold_pipeline page --check   # fail if the page is out of date
"""

import json
import re
import sys

from marigold_pipeline import facts
from marigold_pipeline.config import BATCH, COMMIT_EVERY, PROJECT_DIR, READ_LIMIT, SHARDS
from marigold_pipeline.config import MILESTONE_DIR as FOLDER

PAGE = FOLDER / "kafka_and_kinesis.html"
RESULTS = FOLDER / "results.json"
SCORECARD = PROJECT_DIR / "scorecard" / "scorecard.json"
MARKER = re.compile(r'(<script type="application/json" id="page-data">)(.*?)(</script>)', re.DOTALL)

TITLE = "Kafka and Kinesis"
INTRO = (
    "The same pipeline, with Kafka taken out and Kinesis put in, on a local emulator. "
    "The ideas are the same. The names, the limits and the bill are different."
)

# Each run on Kinesis, and the run on Kafka it is set against: (milestone, scorecard row), or None.
# Milestone 3 has the id check, milestone 2 does not: so a run without the id check is set against milestone 2.
AGAINST = {
    "quiet": (3, None),
    "crash": (3, "crash_reader"),
    "crash_without_id_check": (2, "crash_reader"),
    "crash_checkpoint_first": None,
    "a_reader_joins": (3, "reader_joins"),
    "a_reader_joins_without_id_check": (2, "reader_joins"),
    "a_broken_message": (3, "broken_message"),
    "stop_the_reader": (3, "stop_reader"),
    "stop_one_reader": None,
    "split_a_shard": None,
    "split_children_first": None,
    "stop_the_store": (3, "stop_store"),
}

def changed() -> list[dict]:
    """What changed in the code. The numbers are this folder's settings, the same as milestone 3's (config.py says so)."""
    return [
        {"part": "Send", "kafka": "produce(topic, value, key=wallet)",
         "kinesis": f"put_records(Records=[{{Data, PartitionKey=wallet}}]): at most {BATCH} records a call, and one record per wallet a call"},
        {"part": "Send again", "kafka": "the producer retries, and its idempotence drops the copies",
         "kinesis": "send again only the records that came back with an ErrorCode; nothing drops a copy"},
        {"part": "Make the stream", "kafka": f"create_topics({SHARDS} partitions), with copies on the brokers",
         "kinesis": f"create_stream(ShardCount={SHARDS}): AWS keeps the copies"},
        {"part": "Read", "kafka": f"consume({READ_LIMIT}) from the partitions the group gives the reader",
         "kinesis": f"get_shard_iterator, then get_records(Limit={READ_LIMIT}), following NextShardIterator"},
        {"part": "Keep the reader's place", "kafka": f"commit the next offset to __consumer_offsets, every {COMMIT_EVERY}",
         "kinesis": f"write the last sequence number to a lease table in DynamoDB, every {COMMIT_EVERY}, only while the lease is ours"},
        {"part": "A reader joins or dies", "kafka": "the group rebalances the partitions",
         "kinesis": "a reader takes a lease that has expired, or steals one; the old owner's next renewal or checkpoint is refused"},
        {"part": "Caught up", "kafka": "the position equals the end offset",
         "kinesis": "get_records comes back empty"},
        {"part": "Set aside", "kafka": "a dead-letter topic, with the reason in headers",
         "kinesis": "a dead-letter stream; a record has no headers, so the reason goes inside it"},
        {"part": "More parallel work", "kafka": "add partitions: keys move to new partitions",
         "kinesis": "split a shard: the parent closes, its two children take its range"},
    ]


def kept(results: dict) -> list[str]:
    return [
        f"the fixed stream of {results['transactions']:,} transactions and the answer key",
        "the store, and its id check in one Postgres transaction",
        "the drills, at the same moments of the stream",
        "the compare script",
        "the jobs of milestones 5 and 6, but for their source",
    ]


def _scorecard() -> dict:
    return {(r["milestone"], r["name"]): r for r in json.loads(SCORECARD.read_text())["rows"]}


def _kafka(rows: dict, milestone: int, name: str | None) -> dict:
    """The run on Kafka, from the scorecard: the drill's row, or the milestone's quiet-day rows."""
    if name is None:
        got = {n: rows[(milestone, n)]["value"] for n in ("lost", "doubled", "wrong_minute")}
    else:
        row = rows[(milestone, name)]
        got = {k: row[k] for k in ("lost", "doubled", "wrong_minute", "set_aside") if k in row}
    return {**got, "from": f"milestone {milestone}"}


def _note(run: dict) -> str:
    """A short note, built from the run's own numbers."""
    rid = run["id"]
    if rid == "quiet":
        return f"The {run['wrong_minute']} in the wrong minute are the late payments: this reader adds up by the minute a message arrives, as milestone 3 did."
    if rid == "crash":
        return f"{run['crashes']} crashes. Each restart reads again from the lease's checkpoint: {run['seen_again']} seen again, and {run['doubled']} counted twice."
    if rid == "crash_without_id_check":
        return "The same crashes with the id check taken out. Doubles happen on Kinesis too: nothing in Kinesis drops a record read again."
    if rid == "crash_checkpoint_first":
        return "The place is written before the count. A crash then loses what it had not counted: at-most-once."
    if rid == "a_reader_joins":
        moved = ", ".join(run["moved"]) or "no shard"
        return f"The new reader steals a lease ({moved}). The first reader's next renewal is refused; {run['seen_again']} read again, {run['doubled']} counted twice."
    if rid == "a_reader_joins_without_id_check":
        return "The same join with the id check taken out: the work in hand since the last checkpoint is counted again."
    if rid == "a_broken_message":
        return f"{run['set_aside']} message set aside in the dead-letter stream, fixed by a person and put back, then counted once."
    if rid == "stop_the_reader":
        return "Every reader stops, then starts again from its lease's checkpoint."
    if rid == "stop_one_reader":
        return "One reader stops; its shard waits for it. The others go on."
    if rid == "split_a_shard":
        split = run["split"]
        return (f"{split['parent']} is split while the stream runs, with {split['records_in_parent']} records in it when it closed. "
                f"The reader finishes the parent, then its children: wallets read out of order: {run['order_breaks']}.")
    if rid == "split_children_first":
        return f"The same split, with the children read at once: wallets read out of order: {run['order_breaks']}. Kinesis keeps the order only if the reader finishes the parent first."
    if rid == "stop_the_store":
        return (f"Postgres is stopped for {run['down_seconds']} s. The readers wait and try again ({run['store_retries']} retries); "
                f"readers started again: {run['reader_restarts']}, leases that changed hands: {run['leases_taken_after_the_start']}.")
    return ""


def runs(results: dict, rows: dict) -> list[dict]:
    out = []
    for run in results["runs"]:
        against = AGAINST.get(run["id"])
        kinesis = {k: run[k] for k in ("lost", "doubled", "wrong_minute", "set_aside")}
        out.append({
            "id": run["id"],
            "label": run["label"],
            "kafka": _kafka(rows, *against) if against else None,
            "kinesis": kinesis,
            "note": _note(run),
        })
    why = next(n for n in results["notes"] if n.startswith("stop-the-broker"))
    out.append({"id": "stop_the_broker", "label": "The broker is stopped", "kafka": _kafka(rows, 3, "stop_broker"), "kinesis": None, "note": why})
    return out


def engines(results: dict, rows: dict) -> list[dict]:
    out = []
    for key in ("spark", "flink"):
        engine = results["engines"].get(key)
        if not engine:
            continue
        got = engine["kinesis"]
        kinesis = None if got is None else {k: got[k] for k in ("lost", "doubled", "wrong_minute", "seconds") if k in got}
        out.append({
            "id": key,
            "label": engine["label"],
            "kafka": _kafka(rows, engine["milestone"], None),
            "kinesis": kinesis,
            "note": engine.get("note", ""),
            "not_carried": engine.get("not_carried", []),
        })
    return out


def _runs_by_id(results: dict) -> dict:
    return {run["id"]: run for run in results["runs"]}


def limits(results: dict) -> list[dict]:
    """The AWS limits, each beside what this emulator did with it, when it was measured here."""
    emulator, by_id = results["emulator"], _runs_by_id(results)
    refused = {r["what"]: r for r in emulator["refused"]}

    def said(r: dict) -> str:
        return f"enforced: refused with {r['error']}" if r["refused"] else "not enforced: accepted"

    measured = {
        "one_shard": (f"not enforced: one shard took {emulator['one_shard_records_per_s']:,} records/s of "
                      f"{emulator['small_records']['record_bytes']}-byte records, and in a second burst "
                      f"{emulator['one_shard_mb_per_s']} MB/s of {emulator['big_records']['record_bytes']:,}-byte records, "
                      f"with {emulator['throttled']} calls throttled"),
        "a record over 1 MiB": said(refused["a record over 1 MiB"]),
        "501 records in one call": said(refused["501 records in one call"]),
        "a 257-character key": said(refused["a partition key of 257 characters"]),
        "throttled": f"never seen: {emulator['throttled']} calls throttled, {emulator['failed']} records failed",
        "split-a-shard": (f"works: a shard split while the stream runs, lost {by_id['split_a_shard']['lost']}, "
                          f"counted twice {by_id['split_a_shard']['doubled']}. How often it may be done was not tested"),
    }
    out = []
    for row in facts.LIMITS:
        out.append({
            "limit": row["limit"],
            "value": row["value"],
            "url": row["url"],
            "emulator": measured[row["measured_as"]] if row.get("measured_as") else row["emulator"],
            "note": row.get("note", ""),
        })
    return out


def _as_on_kafka(got: dict, kafka: dict) -> str:
    same = all(got[k] == kafka[k] for k in ("lost", "doubled") if k in kafka)
    return "as on Kafka" if same else f"where on Kafka it lost {kafka['lost']} and counted twice {kafka['doubled']}"


def answer(results: dict, rows: dict) -> dict:
    with_check = [r for r in results["runs"] if r["guarantee"] == "exactly-once"]
    lost, doubled = sum(r["lost"] for r in with_check), sum(r["doubled"] for r in with_check)
    on_kafka = [_kafka(rows, *AGAINST[r["id"]]) for r in with_check if AGAINST.get(r["id"]) and AGAINST[r["id"]][0] == 3]
    kafka_total = {"lost": sum(k["lost"] for k in on_kafka), "doubled": sum(k["doubled"] for k in on_kafka)}
    no_check = _runs_by_id(results)["crash_without_id_check"]
    emulator, write = results["emulator"], facts.LIMITS[0]["value"]
    lines = [
        "Both carry the stream the same way: a key picks the unit, order is kept inside it, and a reader keeps its place.",
        (f"With the id check in the store, {len(with_check)} runs on Kinesis lost {lost} and counted twice {doubled}. "
         f"The same drills on Kafka, in milestone 3, lost {kafka_total['lost']} and counted twice {kafka_total['doubled']}. "
         f"Without the id check, one crash drill counted {no_check['doubled']} twice: the guarantee is the reader's, not the carrier's."),
    ]
    spark, flink = results["engines"].get("spark"), results["engines"].get("flink")
    if spark and spark["kinesis"]:
        k = _kafka(rows, spark["milestone"], None)
        lines.append(f"Milestone 5's Spark job lost {spark['kinesis']['lost']} and counted twice {spark['kinesis']['doubled']} on Kinesis, {_as_on_kafka(spark['kinesis'], k)}.")
    if flink and flink["kinesis"]:
        k = _kafka(rows, flink["milestone"], None)
        lines.append(f"Milestone 6's Flink job lost {flink['kinesis']['lost']} and counted twice {flink['kinesis']['doubled']} on Kinesis, {_as_on_kafka(flink['kinesis'], k)}.")
    lines += [
        f"Kinesis, when the team is on AWS, wants nobody to run brokers, and each key fits under one shard: {write}.",
        "Kafka, when it needs compaction, writing exactly once, keeping data with no time limit, or not depending on one cloud.",
        (f"The emulator took {emulator['one_shard_records_per_s']:,} records a second on one shard and throttled none. "
         "So the limits and the bill on this page come from the AWS documentation, not from this laptop."),
    ]
    return {"question": "Kafka or Kinesis, and why?", "lines": lines}


def _pick(rows: list[dict], keys: tuple[str, ...]) -> list[dict]:
    return [{k: row[k] for k in keys if k in row} for row in rows]


def build() -> dict:
    results, rows = json.loads(RESULTS.read_text()), _scorecard()
    return {
        "title": TITLE,
        "intro": INTRO,
        "read_on": facts.READ_ON,
        "measured_on": results["measured_on"],
        "answer": answer(results, rows),
        "swap": {
            "changed": changed(),
            "kept": kept(results),
            "shards": _pick(results["shards"], ("id", "from", "to", "records")),
            "excerpt": results["excerpt"],
            "leases": results["leases"],
            "runs": runs(results, rows),
            "engines": engines(results, rows),
            "notes": results["notes"],
        },
        "words": _pick(facts.WORDS, ("idea", "kafka", "kinesis", "kafka_url", "kinesis_url", "note")),
        "emulator": {
            **{k: results["emulator"][k] for k in ("one_shard_records_per_s", "one_shard_mb_per_s", "failed", "throttled", "refused")},
            "small_record_bytes": results["emulator"]["small_records"]["record_bytes"],
            "big_record_bytes": results["emulator"]["big_records"]["record_bytes"],
        },
        "limits": limits(results),
        "prices": _pick(facts.PRICES, ("item", "price", "url", "note")),
        "prices_note": facts.PRICES_NOTE,
        "not_shown": _pick(facts.NOT_SHOWN, ("what", "why")),
        "carriers": _pick(facts.CARRIERS, ("name", "what", "stream", "unit", "place", "url")),
        "words_new": facts.WORDS_NEW,
    }


def page_data() -> dict:
    return json.loads(MARKER.search(PAGE.read_text(encoding="utf-8")).group(2))


def _write(data: dict) -> None:
    html = PAGE.read_text(encoding="utf-8")
    block = "\n" + json.dumps(data, indent=1, ensure_ascii=False) + "\n"
    PAGE.write_text(MARKER.sub(lambda m: m.group(1) + block + m.group(3), html, count=1), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    check = "--check" in (argv if argv is not None else sys.argv[1:])
    data = build()
    if check:
        if page_data() != data:
            print(f"{PAGE.name} is out of date. Run: uv run python -m marigold_pipeline page")
            return 1
        print(f"{PAGE.name} is up to date.")
        return 0
    _write(data)
    print(f"Wrote {PAGE.name}: {len(data['swap']['runs'])} runs, {len(data['swap']['engines'])} engines, {len(data['words'])} words.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
