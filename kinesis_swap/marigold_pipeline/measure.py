"""Measure the swap, and write every number the comparison page shows into results.json.

    uv run python -m marigold_pipeline measure

It plays each drill of milestone 3 on Kinesis, the new split-a-shard drill, and the store that
goes down on real time. It measures what the emulator takes on one shard, and which size limits
it does enforce. It keeps the shard map, the first records of the stream and the lease table,
for the page's drawing. The engines' results (milestones 5 and 6 on Kinesis) are written by
`engines`, into the same file. `measure` keeps them.

Numbers from here depend on the computer, and on the emulator. None of them is a number of the
real Kinesis service.
"""

import json
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from datetime import date
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from compare import tables
from compare.compare import compare
from generator import play as stream
from marigold_pipeline import kinesis_tools, scripts
from marigold_pipeline.config import (
    KEYS,
    KINESIS,
    LEASE_SECONDS,
    MILESTONE_DIR,
    REGION,
    SHARDS,
    STORE,
    Space,
)
from marigold_pipeline.leases import Leases
from marigold_pipeline.pipeline import Run, get, play

RESULTS = MILESTONE_DIR / "results.json"
SPACE = "k_pages"
ONE_SHARD = "transactions.k_pages.one_shard"
TRANSACTIONS = len(stream.in_order())  # every transaction of the stream, counted once

# Each run: its id, what the page calls it, the drill, and how it is played.
RUNS = (
    ("quiet", "A quiet day", "none", {}),
    ("crash", "The reader crashes three times", "crash-the-reader", {}),
    ("crash_without_id_check", "The reader crashes three times, without the id check", "crash-the-reader", {"guarantee": "at-least-once"}),
    ("crash_checkpoint_first", "The reader crashes three times, checkpoint first", "crash-the-reader", {"guarantee": "at-most-once"}),
    ("a_reader_joins", "A second reader joins and steals a lease", "a-reader-joins", {}),
    ("a_reader_joins_without_id_check", "A second reader joins, without the id check", "a-reader-joins", {"guarantee": "at-least-once"}),
    ("a_broken_message", "One broken message, set aside and put back", "a-broken-message", {"replay_fixed": True}),
    ("stop_the_reader", "The readers stop for ten seconds", "stop-the-reader", {}),
    ("stop_one_reader", "One reader of three stops for ten seconds", "stop-one-reader", {}),
    ("split_a_shard", "A shard is split while it is read", "split-a-shard", {}),
    ("split_children_first", "A shard is split, and its children are read at once", "split-a-shard", {"parent_first": False}),
)


def _row(run_id: str, label: str, run: Run, seconds: float, **more) -> dict:
    return {
        "id": run_id,
        "label": label,
        "drill": run.drill.name,
        "guarantee": run.guarantee,
        "lost": run.result["lost"],
        "doubled": run.result["doubled"],
        "wrong_minute": run.result["wrong_minute"],
        "set_aside": run.set_aside,
        "sent": run.sent,
        "counted": run.counted,
        "seen_again": run.seen_again,
        "never_counted": run.never_counted,
        "counted_again": run.counted_again,
        "crashes": run.crashes,
        "replayed": run.replayed,
        "moved": run.moved,
        "split": run.split,
        "order_breaks": run.order_breaks,
        "seconds": round(seconds, 1),
        **more,
    }


def shard_map(where: Space, held: dict[str, int]) -> list[dict]:
    """Every shard of the stream: its id, its range of hash keys from 0 to 1, how many records were put in it."""
    return [
        {
            "id": s["ShardId"],
            "from": round(kinesis_tools.fraction(s["HashKeyRange"]["StartingHashKey"]), 4),
            "to": round(kinesis_tools.fraction(s["HashKeyRange"]["EndingHashKey"]), 4),
            "records": held.get(s["ShardId"], 0),
            "open": kinesis_tools.is_open(s),
            "parent": s.get("ParentShardId", ""),
        }
        for s in kinesis_tools.shards(where)
    ]


def excerpt(run: Run, count: int = 12) -> list[dict]:
    """The first records of the stream as they really went in: shard and sequence number from Kinesis's answer."""
    rows = []
    for m in stream.stream()[:count]:
        event = json.loads(m.text)
        rows.append(
            {
                "transaction_id": m.transaction_id,
                "wallet": m.wallet_id,
                "kind": m.kind,
                "amount": event["amount"],
                "shard": run.shard_of[m.transaction_id],
                "sequence": run.sequence_of[m.transaction_id],
            }
        )
    return rows


# ---- the emulator, on one shard


def _bare_client():
    """A client that never tries again by itself, so a refused or throttled call is seen."""
    return boto3.client("kinesis", endpoint_url=KINESIS, region_name=REGION, config=Config(retries={"max_attempts": 1, "mode": "standard"}), **KEYS)


def _burst(client, records: list[dict], seconds: float, most_bytes: int) -> dict:
    """Put the same batch again and again for `seconds`, or until `most_bytes` are sent. Count what is taken and refused."""
    taken = failed = throttled = calls = sent_bytes = 0
    size = sum(len(r["Data"]) for r in records)
    began = time.monotonic()
    while time.monotonic() - began < seconds and sent_bytes < most_bytes:
        calls += 1
        try:
            answer = client.put_records(StreamName=ONE_SHARD, Records=records)
            failed += answer["FailedRecordCount"]
            taken += len(records) - answer["FailedRecordCount"]
            sent_bytes += size
        except ClientError as error:
            if error.response["Error"]["Code"] in ("ProvisionedThroughputExceededException", "LimitExceededException", "ThrottlingException"):
                throttled += 1
            else:
                raise
    took = time.monotonic() - began
    return {
        "seconds": round(took, 2),
        "calls": calls,
        "records": taken,
        "record_bytes": len(records[0]["Data"]),
        "records_per_s": round(taken / took),
        "mb_per_s": round(taken * len(records[0]["Data"]) / took / 1_000_000, 1),
        "failed_records": failed,
        "throttled_calls": throttled,
    }


def emulator(seconds: float = 10.0) -> dict:
    """What the emulator takes on ONE shard, for about ten seconds, and which limits of one request it enforces.

    AWS allows one shard 1 MB/s or 1,000 records/s of writes, and refuses more with
    ProvisionedThroughputExceededException. Here we put far more, and count the refusals.
    """
    client = _bare_client()
    kinesis_tools.delete_stream(ONE_SHARD)
    kinesis_tools.make_stream(ONE_SHARD, 1)
    try:
        lines = [m.text.encode() for m in stream.stream()[:500]]  # real messages, about 220 bytes each
        small = _burst(client, [{"Data": line, "PartitionKey": "W001"} for line in lines], seconds / 2, 150_000_000)
        small["record_bytes"] = round(sum(len(line) for line in lines) / len(lines))
        small["mb_per_s"] = round(small["records"] * small["record_bytes"] / small["seconds"] / 1_000_000, 1)
        big = _burst(client, [{"Data": b"x" * 100_000, "PartitionKey": "W001"}] * 20, seconds / 2, 150_000_000)
        iterator = client.get_shard_iterator(StreamName=ONE_SHARD, ShardId="shardId-000000000000", ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        reads, read_errors, began = 0, 0, time.monotonic()
        while time.monotonic() - began < 2.0:
            try:
                client.get_records(ShardIterator=iterator, Limit=1)
                reads += 1
            except ClientError:
                read_errors += 1
        read_seconds = time.monotonic() - began
        refused = []
        for what, call in (
            ("a record over 1 MiB", lambda: client.put_record(StreamName=ONE_SHARD, PartitionKey="k", Data=b"x" * (1024 * 1024 + 1))),
            ("501 records in one call", lambda: client.put_records(StreamName=ONE_SHARD, Records=[{"Data": b"x", "PartitionKey": "k"}] * 501)),
            ("a partition key of 257 characters", lambda: client.put_record(StreamName=ONE_SHARD, PartitionKey="k" * 257, Data=b"x")),
        ):
            try:
                call()
                refused.append({"what": what, "refused": False, "error": ""})
            except ClientError as error:
                refused.append({"what": what, "refused": True, "error": error.response["Error"]["Code"]})
    finally:
        kinesis_tools.delete_stream(ONE_SHARD)
    return {
        "one_shard_records_per_s": small["records_per_s"],
        "one_shard_mb_per_s": big["mb_per_s"],
        "failed": small["failed_records"] + big["failed_records"],
        "throttled": small["throttled_calls"] + big["throttled_calls"],
        "get_records_calls_per_s": round(reads / read_seconds),
        "get_records_errors": read_errors,
        "small_records": small,
        "big_records": big,
        "refused": refused,
    }


# ---- the store goes down, on real time


def _docker(*words: str) -> str:
    return subprocess.run(["docker", *words], capture_output=True, text=True, timeout=120).stdout.strip()


def _reader(where: Space, n: int, logs: Path) -> subprocess.Popen:
    command = [sys.executable, "-u", "-m", "marigold_pipeline", "--space", where.name, "read", "--name", f"reader-{n + 1}"]
    with open(logs / f"reader-{n + 1}.{time.monotonic_ns()}.log", "w") as log:
        return subprocess.Popen(command, cwd=MILESTONE_DIR, stdout=log)


def _readers(where: Space, logs: Path, count: int = SHARDS) -> list[subprocess.Popen]:
    """Start `count` readers as their own programs, and wait until each holds a lease of its own."""
    team = [_reader(where, n, logs) for n in range(count)]
    deadline, leases = time.monotonic() + 60, Leases(where)
    while time.monotonic() < deadline:
        try:
            owners = Counter(r["owner"] for r in leases.rows() if r["owner"])
            if len(owners) == count and sum(owners.values()) == SHARDS:
                return team
        except ClientError:
            pass  # the first reader is still making the table
        time.sleep(0.5)
    _stop(team)
    raise TimeoutError("The readers did not share the shards within a minute.")


def _stop(team: list[subprocess.Popen]) -> None:
    for reader in team:
        if reader.poll() is None:
            reader.terminate()  # a tidy stop: the reader checkpoints, and gives its leases back
    for reader in team:
        try:
            reader.wait(timeout=20)
        except subprocess.TimeoutExpired:
            reader.kill()


def _counted(where: Space) -> int:
    return sum(w["transactions"] for w in tables.read_postgres(STORE, where.schema)["wallet_balance"].values())


def stop_a_container(container: str = "marigold-store", down_for: float = 20.0, speed: float = 300.0) -> dict:
    """A drill on real time, as milestone 3's: play the whole stream fast, and stop one container in the middle.

    Three real readers run as three programs, sharing the shards through the lease table. A
    reader that dies is started again, as an operator would. At the end the dashboard is held
    against the answer key.
    """
    where = Space(SPACE)
    kinesis_tools.reset(where)
    logs = Path(tempfile.mkdtemp(prefix="k_pages_readers_"))
    team = _readers(where, logs)

    def takes() -> int:  # every take prints "took", a steal too
        return sum(len(re.findall(r": took ", log.read_text())) for log in logs.glob("*.log"))

    settled = takes()
    for _ in range(20):  # a reader prints its take after it opens the shard: wait until the logs are still
        time.sleep(0.5)
        if takes() == settled:
            break
        settled = takes()
    restarts, done, down_seconds = 0, {}, 0.0
    began = time.monotonic()

    def phones() -> None:
        done.update(scripts.send(where, speed, quiet=True))

    sending = threading.Thread(target=phones)
    sending.start()
    try:
        time.sleep(6)
        _docker("stop", container)
        stopped = time.monotonic()
        time.sleep(down_for)
        _docker("start", container)
        while "healthy" not in _docker("inspect", "--format", "{{.State.Health.Status}}", container):
            time.sleep(0.5)
        down_seconds = time.monotonic() - stopped
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            for n, reader in enumerate(team):  # the operator: start a reader that died
                if reader.poll() is not None:
                    restarts += 1
                    team[n] = _reader(where, n, logs)
            if not sending.is_alive() and _counted(where) >= TRANSACTIONS:
                break
            time.sleep(1)
        sending.join(timeout=60)
        time.sleep(3)
    finally:
        _stop(team)
        if "running" not in _docker("inspect", "--format", "{{.State.Status}}", container):
            _docker("start", container)
    said = "".join(p.read_text() for p in sorted(logs.glob("*.log")))
    shutil.rmtree(logs, ignore_errors=True)
    result = compare(tables.read_postgres(STORE, where.schema))
    return {
        "id": "stop_the_store",
        "label": f"The store is down for {down_for:.0f} seconds",
        "drill": "stop-the-store",
        "guarantee": "exactly-once",
        "container": container,
        "down_seconds": round(down_seconds, 1),
        "sent": done.get("sent", 0),
        "reader_restarts": restarts,
        "store_retries": sum(int(n) for n in re.findall(r"(\d+) retries of the store", said)),
        "leases_taken_after_the_start": len(re.findall(r": took ", said)) - settled,
        "lost": result["lost"],
        "doubled": result["doubled"],
        "wrong_minute": result["wrong_minute"],
        "set_aside": 0,
        "seconds": round(time.monotonic() - began, 1),
    }


# ---- where it ran

def notes(sequence: str) -> list[str]:
    """What the page must say beside the numbers: what could not be run on Kinesis, and why."""
    return [
        "stop-the-broker is not run on Kinesis. There is one emulator and it keeps no copies; stopping it would also stop the S3 the engines checkpoint to. On AWS, Kinesis keeps the copies itself, and there is no broker to stop.",
        "The idempotent producer of milestone 3 has no Kinesis twin. A put_records call that is sent again writes the records again. Only the reader's id check catches them.",
        "The lease table is our own, made the way the Kinesis Client Library makes its table in DynamoDB. The Kinesis Client Library itself is a Java library and is not used here.",
        "stop-one-reader finds the reader's shard before sending: the MD5 of the wallet, inside a shard's range of hash keys. Milestone 3 sent a probe message to learn the partition.",
        f"crash-the-reader restarts the reader under the same name, so it takes its own lease back at once. A reader under another name would wait for the lease to expire, {LEASE_SECONDS:.0f} seconds.",
        f"A sequence number from the emulator is {len(sequence)} digits long, such as {sequence}. Inside a shard they only went up.",
        "The engines (milestones 5 and 6 on Kinesis) read a stream that is never split: on this emulator both engines go wrong on a split stream (the spike, rows 8b and 9c).",
    ]


def machine() -> dict:
    """The computer and the emulator these numbers were measured on."""
    mac = subprocess.run(["sw_vers", "-productVersion"], capture_output=True, text=True).stdout.strip()
    docker = _docker("info", "--format", "{{.ServerVersion}} {{.MemTotal}}").split()
    image = _docker("inspect", "--format", "{{.Config.Image}}", "marigold-s3")
    memory = f"{int(docker[1]) / 2**30:.2f} GiB" if len(docker) == 2 else "unknown"
    text = f"{platform.machine()}, macOS {mac}, Docker {docker[0] if docker else 'unknown'} with {memory}, emulator {image}"
    return {"date": date.today().isoformat(), "machine": text, "emulator": image}


def measure(runs: tuple = RUNS, store_down: bool = True, quiet: bool = False) -> dict:
    """Run everything, and write results.json. Keeps the engines' entry that `engines` wrote."""
    began = time.monotonic()
    where = Space(SPACE)
    rows, extra = [], {}
    for run_id, label, drill, how in runs:
        start = time.monotonic()
        run = play(get(drill), where, **how)
        rows.append(_row(run_id, label, run, time.monotonic() - start))
        if not quiet:
            r = rows[-1]
            print(f"{run_id:<34} lost {r['lost']:>3}  doubled {r['doubled']:>3}  wrong minute {r['wrong_minute']:>3}  set aside {r['set_aside']}  order breaks {r['order_breaks']}  ({r['seconds']} s)", flush=True)
        if run_id == "quiet":
            extra["shards"] = shard_map(where, run.per_shard)
            extra["excerpt"] = excerpt(run)
            extra["leases"] = run.leases
        if run_id == "split_a_shard":
            extra["split_shards"] = shard_map(where, run.per_shard)
    if store_down:
        rows.append(stop_a_container("marigold-store"))
        if not quiet:
            r = rows[-1]
            print(f"{'stop_the_store':<34} lost {r['lost']:>3}  doubled {r['doubled']:>3}  down {r['down_seconds']} s, {r['store_retries']} retries, {r['leases_taken_after_the_start']} leases taken over  ({r['seconds']} s)", flush=True)
    found = emulator()
    if not quiet:
        print(f"emulator, one shard: {found['one_shard_records_per_s']:,} records/s, {found['one_shard_mb_per_s']} MB/s, failed {found['failed']}, throttled {found['throttled']}", flush=True)
    kept = {}
    if RESULTS.exists():
        kept = json.loads(RESULTS.read_text()).get("engines", {})
    when = machine()
    results = {
        "measured_on": f"{when['date']}, {when['machine']}",
        "date": when["date"],
        "machine": when["machine"],
        "emulator_image": when["emulator"],
        "space": SPACE,
        "transactions": TRANSACTIONS,
        "shards": extra.get("shards", []),
        "split_shards": extra.get("split_shards", []),
        "excerpt": extra.get("excerpt", []),
        "leases": extra.get("leases", []),
        "runs": rows,
        "emulator": found,
        "engines": kept,
        "notes": notes(extra["excerpt"][0]["sequence"] if extra.get("excerpt") else ""),
        "seconds": round(time.monotonic() - began, 1),
    }
    RESULTS.write_text(json.dumps(results, indent=1) + "\n")
    return results
