"""Small helpers for the milestone 5 lab.

Nothing here is hidden magic. Open this file any time you want to see how
something works.
"""

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

LAB_DIR = Path(__file__).resolve().parent
MILESTONE_DIR = LAB_DIR.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]

# Lets a notebook write `from marigold_pipeline import ...` (the production code).
if str(MILESTONE_DIR) not in sys.path:
    sys.path.insert(0, str(MILESTONE_DIR))

from compare import tables  # noqa: E402
from compare.compare import compare, load_key, three_counts  # noqa: E402
from generator import play as stream  # noqa: E402
from marigold_pipeline import kafka_tools, objectstore, registry  # noqa: E402
from marigold_pipeline.config import KAFKA, STORE, Space  # noqa: E402
from marigold_pipeline.sender import Sender  # noqa: E402
from marigold_pipeline.store import make_tables  # noqa: E402

# Everything the lab makes is in this space. It is not your own run (m5), and it is emptied often.
LAB = Space("m5_lab")

pd.set_option("display.max_rows", 60)
pd.set_option("display.width", 170)
pd.set_option("display.max_colwidth", 70)


def check_setup() -> bool:
    """Say whether Kafka, the store, the registry and the object store are running."""
    if not kafka_tools.is_up():
        print("Kafka does not answer. From the project folder:  docker compose --profile m5 up -d")
        return False
    if not objectstore.is_up():
        print(
            "The object store does not answer on port 4566. From the project folder:  docker compose --profile m5 up -d"
        )
        return False
    brokers = sorted(kafka_tools.admin().list_topics(timeout=10).brokers)
    print(f"Kafka is running: brokers {brokers} on {KAFKA}.")
    make_tables(STORE, LAB.schema)
    print("The store is running: Postgres on port 5460.")
    print("The schema registry is running:", registry.is_up())
    objectstore.ensure_bucket()
    print("The object store is running: an emulated S3 on port 4566, bucket", objectstore.BUCKET)
    return True


# ---- The stream -------------------------------------------------------------


def messages(start: str = "11:30", end: str = "13:01", extras: tuple = ("resend",)) -> list:
    """The messages the phones send from `start` up to `end`, in the order they are sent."""
    day = "2026-11-27T"
    return [m for m in stream.stream(extras) if day + start <= m.sent_time.isoformat() < day + end]


def events(some: list | None = None) -> pd.DataFrame:
    """The messages as a table of their fields, as a reader sees them. A cut-off message is left out."""
    rows = []
    for m in some if some is not None else messages():
        try:
            rows.append(json.loads(m.text))
        except ValueError:
            continue
    return pd.DataFrame(rows)


def spark_events(some: list | None = None, guard_clock: bool = True):
    """The messages as a Spark table, held against the contract: as the job sees them, but all at once."""
    from marigold_pipeline.job import judged, session

    columns = [
        "transaction_id",
        "wallet_id",
        "kind",
        "amount",
        "merchant_id",
        "merchant_category",
        "event_time",
        "sent_time",
    ]
    rows = [tuple(str(row.get(c, "")) for c in columns) for row in events(some).to_dict("records")]
    return judged(
        session().createDataFrame(rows, ", ".join(f"{c} string" for c in columns)), guard_clock
    )


def table(rows: list[dict], columns: list[str] | None = None) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    return frame[columns] if columns else frame


def money(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


# ---- Kafka, the object store and the store ------------------------------------


def fresh_start() -> None:
    """Empty the lab's space: a new empty topic, no checkpoints, empty tables."""
    kafka_tools.reset(LAB)
    objectstore.forget(LAB)
    make_tables(STORE, LAB.schema, empty=True)
    print(
        f"Empty: topic {LAB.topic}, checkpoints s3a://{objectstore.BUCKET}/{LAB.name}/, schema {LAB.schema}."
    )


def send(some: list) -> int:
    """Send messages to the lab's topic in Avro, version 2, as the phones do."""
    sender = Sender(LAB, version=2)
    for message in some:
        sender.send(message)
    sender.flush()
    return sender.sent


def checkpoint_files() -> pd.DataFrame:
    """The files the job keeps in the object store, by query and by folder."""
    rows = []
    for key in objectstore.objects(LAB.name + "/"):
        parts = key.split("/")
        rows.append(
            {
                "query": parts[1],
                "folder": parts[2] if len(parts) > 3 else "(top)",
                "file": "/".join(parts[3:]) or parts[-1],
            }
        )
    frame = pd.DataFrame(rows, columns=["query", "folder", "file"])
    return frame.groupby(["query", "folder"]).size().rename("files").reset_index()


def dead_letters() -> pd.DataFrame:
    found = kafka_tools.dead_letters(LAB)
    return pd.DataFrame(
        [
            {"reason": m.get("reason"), "partition": m.get("partition"), "offset": m.get("offset")}
            for m in found
        ],
        columns=["reason", "partition", "offset"],
    )


def dashboard_minute(minute: str) -> pd.DataFrame:
    """The dashboard's rows of one minute, such as 12:14, next to the answer key."""
    made = tables.read_postgres(STORE, LAB.schema)["money_per_minute"]
    key = load_key()["money_per_minute"]
    rows = []
    for (when, category), row in sorted(key.items()):
        if when.endswith(minute):
            got = made.get((when, category), {"payments": 0, "amount_cents": 0})
            rows.append(
                {
                    "minute": when[-5:],
                    "category": category,
                    "dashboard": money(got["amount_cents"]),
                    "answer key": money(row["amount_cents"]),
                    "equal": got["amount_cents"] == row["amount_cents"],
                }
            )
    return pd.DataFrame(rows)


def compare_now() -> dict:
    result = compare(tables.read_postgres(STORE, LAB.schema))
    print(three_counts(result))
    return result


def watermarks(run) -> pd.DataFrame:
    """After each five minutes of the stream: the job's watermark, when the stream's clock reached the end of them."""
    from marigold_pipeline.flow_data import chunk_end

    return pd.DataFrame(
        [
            {"the stream's clock": chunk_end(m), "the job's watermark": (w or "")[11:19]}
            for m, w in run.watermarks
        ]
    )


# ---- Commands -----------------------------------------------------------------


def run(command: str, show: int | None = None) -> None:
    """Run one command from this milestone's folder, and print what it prints."""
    print(f"$ {command}\n")
    done = subprocess.run(
        command.split(), cwd=MILESTONE_DIR, capture_output=True, text=True, timeout=900
    )
    out = (done.stdout + done.stderr).splitlines()
    print("\n".join(out if show is None else out[:show]))
