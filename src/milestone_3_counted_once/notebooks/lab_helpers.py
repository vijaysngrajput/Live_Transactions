"""Small helpers for the milestone 3 lab.

Nothing here is hidden magic. Open this file any time you want to see how
something works.
"""

import json
import re
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
from confluent_kafka import Consumer, TopicPartition
from IPython.display import Markdown, display

LAB_DIR = Path(__file__).resolve().parent
MILESTONE_DIR = LAB_DIR.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]
RESULTS_DIR = LAB_DIR / "results"

# Lets a notebook write `from marigold_pipeline import ...` (the production code).
if str(MILESTONE_DIR) not in sys.path:
    sys.path.insert(0, str(MILESTONE_DIR))

from compare import tables  # noqa: E402
from compare.compare import compare, load_key, three_counts  # noqa: E402
from generator import play as stream  # noqa: E402
from marigold_pipeline import kafka_tools  # noqa: E402
from marigold_pipeline.config import KAFKA, STORE, Space  # noqa: E402
from marigold_pipeline.sender import Sender  # noqa: E402
from marigold_pipeline.store import below_zero, make_tables  # noqa: E402

# Everything the lab makes is in this space. It is not your own run (m3), and it is emptied often.
LAB = Space("m3_lab")

pd.set_option("display.max_rows", 60)
pd.set_option("display.width", 170)
pd.set_option("display.max_colwidth", 70)


def check_setup() -> bool:
    """Say whether Kafka and the store are running."""
    if not kafka_tools.is_up():
        print("Kafka does not answer. From the project folder:  docker compose --profile m2 up -d")
        return False
    brokers = sorted(kafka_tools.admin().list_topics(timeout=10).brokers)
    print(f"Kafka is running: brokers {brokers} on {KAFKA}.")
    make_tables(STORE, LAB.schema)
    print("The store is running: Postgres on port 5460.")
    return True


# ---- The stream -------------------------------------------------------------


def messages(start: str = "11:30", end: str = "13:00", extras: tuple = ("resend",)) -> list:
    """The messages the phones send from `start` up to `end`, in the order they are sent."""
    day = "2026-11-27T"
    return [m for m in stream.stream(extras) if day + start <= m.sent_time.isoformat() < day + end]


def table(rows: list[dict], columns: list[str] | None = None) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    return frame[columns] if columns else frame


# ---- Kafka -------------------------------------------------------------------


def fresh_start(partitions: int = 3) -> None:
    """Empty the lab's space: a new empty topic, no committed offsets, empty tables."""
    kafka_tools.reset(LAB, partitions)
    make_tables(STORE, LAB.schema, empty=True)
    print(f"Empty: topic {LAB.topic} with {partitions} partition{'s' if partitions > 1 else ''}, group {LAB.group}, schema {LAB.schema}.")


def send(some: list, keyed: bool = True, **settings) -> dict:
    """Send messages to the lab's topic. Returns the partition each transaction went to."""
    sender = Sender(LAB, keyed, settings=settings or None)
    for message in some:
        sender.send(message)
    sender.flush()
    return sender.partition_of


def read_partition(partition: int, start: int = 0, limit: int = 10, topic: str | None = None) -> pd.DataFrame:
    """Look into one partition from an offset. It only looks: it joins no group and commits nothing."""
    # "earliest": if the offset we ask for was deleted already, start at the oldest message that is left
    looker = Consumer({"bootstrap.servers": KAFKA, "group.id": "lab.looker", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    looker.assign([TopicPartition(topic or LAB.topic, partition, start)])
    rows, empty = [], 0
    while len(rows) < limit and empty < 3:
        record = looker.poll(1.0)
        if record is None or record.error():
            empty += 1
            continue
        try:
            what = json.loads(record.value())
            text = f"{what['transaction_id']}  {what['kind']}  {what['amount']}"
        except ValueError:
            text = record.value().decode()[:40] + "…"
        rows.append({"partition": record.partition(), "offset": record.offset(), "key": (record.key() or b"").decode() or "(none)", "message": text})
    looker.close()
    return pd.DataFrame(rows, columns=["partition", "offset", "key", "message"])


def describe_topic(topic: str | None = None) -> pd.DataFrame:
    """For every partition: which broker leads it, which brokers have a copy, and which copies are in step."""
    found = kafka_tools.admin().list_topics(timeout=10).topics[topic or LAB.topic]
    return pd.DataFrame(
        [
            {"partition": p.id, "leader": f"broker {p.leader}", "copies on": sorted(p.replicas), "in step": sorted(p.isrs)}
            for p in sorted(found.partitions.values(), key=lambda p: p.id)
        ]
    )


def members(group: str | None = None) -> pd.DataFrame:
    """Who is in the consumer group, and which partitions each reader has."""
    client = kafka_tools.admin()
    found = client.describe_consumer_groups([group or LAB.group])[group or LAB.group].result(timeout=10)
    rows = [{"reader": m.client_id, "partitions": sorted(tp.partition for tp in m.assignment.topic_partitions)} for m in found.members]
    return pd.DataFrame(sorted(rows, key=lambda r: r["reader"]), columns=["reader", "partitions"])


def lag() -> pd.DataFrame:
    return pd.DataFrame(kafka_tools.lag(LAB))


def dead_letters() -> pd.DataFrame:
    """What is in the lab's dead-letter queue, and why each message was set aside."""
    found = kafka_tools.dead_letters(LAB)
    columns = ["reason", "partition", "offset", "value"]
    return pd.DataFrame([{**m, "value": m["value"][:60] + ("…" if len(m["value"]) > 60 else "")} for m in found], columns=columns)


def ids_counted() -> int:
    """How many transaction ids the store remembers."""
    import psycopg

    with psycopg.connect(STORE) as db:
        return db.execute(f'SELECT count(*) FROM "{LAB.schema}".counted').fetchone()[0]


# ---- The store ---------------------------------------------------------------


def money(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def counted() -> int:
    wallets = tables.read_postgres(STORE, LAB.schema)["wallet_balance"]
    return sum(w["transactions"] for w in wallets.values())


def wallet(wallet_id: str) -> None:
    """One wallet: the dashboard, its lowest balance ever, and the answer key."""
    none = {"balance_cents": 0, "transactions": 0}
    made = tables.read_postgres(STORE, LAB.schema)["wallet_balance"].get(wallet_id, none)
    key = load_key()["wallet_balance"].get(wallet_id, none)
    lowest = below_zero(STORE, LAB.schema).get(wallet_id, 0)
    print(f"wallet {wallet_id}   dashboard: {made['transactions']} transactions, {money(made['balance_cents'])}, lowest ever {money(lowest)}"
          f"   answer key: {key['transactions']} transactions, {money(key['balance_cents'])}")


def wallets_below_zero() -> int:
    return len(below_zero(STORE, LAB.schema))


def compare_now() -> dict:
    result = compare(tables.read_postgres(STORE, LAB.schema))
    print(three_counts(result))
    return result


# ---- Commands and programs --------------------------------------------------


def run(command: str, show: int | None = None) -> None:
    """Run one command from this milestone's folder, and print what it prints."""
    print(f"$ {command}\n")
    done = subprocess.run(command.split(), cwd=MILESTONE_DIR, capture_output=True, text=True, timeout=600)
    out = (done.stdout + done.stderr).splitlines()
    print("\n".join(out if show is None else out[:show]))


def docker(*words: str) -> str:
    return subprocess.run(["docker", *words], capture_output=True, text=True, timeout=120).stdout.strip()


def wait_for(container: str, seconds: int = 90) -> None:
    """Wait until a container says it is healthy."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and docker("inspect", "--format", "{{.State.Health.Status}}", container) != "healthy":
        time.sleep(1)
    print(f"{container}: {docker('inspect', '--format', '{{.State.Health.Status}}', container)}")


def start_reader(name: str) -> subprocess.Popen:
    """Start a reader as its own program, as in another terminal. Stop it with stop_reader."""
    command = [sys.executable, "-u", "-m", "marigold_pipeline", "--space", LAB.name, "read", "--name", name]
    process = subprocess.Popen(command, cwd=MILESTONE_DIR, stdout=subprocess.PIPE, text=True)
    print(process.stdout.readline().strip())
    return process


def stop_reader(process: subprocess.Popen) -> None:
    process.terminate()
    process.wait(timeout=30)
    print("stopped tidily: it committed, and left the group.")


def wait_for_group(readers: int, seconds: int = 40) -> pd.DataFrame:
    """Wait until the group has this many readers, and every partition has one of them."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        found = members()
        owned = [len(p) for p in found["partitions"]]
        if len(found) == readers and sum(owned) == 3 and min(owned) >= 1:  # everybody has a partition
            return found
        time.sleep(0.5)
    return members()


# ---- Small things -----------------------------------------------------------


def show_doc(name: str, heading: str) -> None:
    text = (MILESTONE_DIR / "docs" / name).read_text()
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", text, re.M | re.S)
    if not match:
        raise ValueError(f"There is no section '{heading}' in {name}")
    display(Markdown(f"**From `docs/{name}`, section {heading}**\n\n{match.group(1).strip()}"))


def save_result(name: str, value) -> None:
    RESULTS_DIR.mkdir(exist_ok=True)
    path = RESULTS_DIR / f"{name}.json"
    path.write_text(json.dumps(value, indent=2) + "\n")
    print(f"Saved {path.relative_to(MILESTONE_DIR)}")


def load_result(name: str):
    path = RESULTS_DIR / f"{name}.json"
    if not path.exists():
        raise FileNotFoundError(f"Run the earlier notebooks first: {path.name} is not there yet.")
    return json.loads(path.read_text())
