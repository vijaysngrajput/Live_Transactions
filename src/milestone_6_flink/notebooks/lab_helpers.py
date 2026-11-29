"""Small helpers for the milestone 6 lab.

Nothing here is hidden magic. Open this file any time you want to see how
something works. The Flink job runs inside the Flink cluster; the lab talks to it through
marigold_pipeline/flink.py, the way a person would through the Flink screen.
"""

import json
import subprocess
import sys
import urllib.request
from pathlib import Path

import pandas as pd

LAB_DIR = Path(__file__).resolve().parent
MILESTONE_DIR = LAB_DIR.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]

if str(MILESTONE_DIR) not in sys.path:
    sys.path.insert(0, str(MILESTONE_DIR))

from compare import tables  # noqa: E402
from compare.compare import compare, three_counts  # noqa: E402
from generator import play as stream  # noqa: E402
from generator.play import Sent  # noqa: E402
from marigold_pipeline import flink, kafka_tools, objectstore, registry  # noqa: E402
from marigold_pipeline.config import FLINK, STORE, Space  # noqa: E402
from marigold_pipeline.sender import Sender  # noqa: E402
from marigold_pipeline.store import make_tables  # noqa: E402

# Everything the lab makes is in this space. It is not your own run (m6), and it is emptied often.
LAB = Space("m6_lab")

pd.set_option("display.max_rows", 60)
pd.set_option("display.width", 170)
pd.set_option("display.max_colwidth", 80)


def check_setup() -> bool:
    """Say whether Kafka, the store, the registry, the object store and the Flink cluster are running."""
    if not kafka_tools.is_up() or not objectstore.is_up():
        print(
            "Kafka or the object store does not answer. From the project folder:  docker compose --profile m6 up -d"
        )
        return False
    if not flink.is_up():
        print(
            "The Flink cluster does not answer on",
            FLINK,
            ". From the project folder:  docker compose --profile m6 up -d",
        )
        return False
    make_tables(STORE, LAB.schema)
    objectstore.ensure_bucket()
    print(
        "Kafka, the store, the object store are running. The schema registry is running:",
        registry.is_up(),
    )
    print("The Flink cluster is running. Its screen:", FLINK)
    return True


def rest(path: str) -> dict:
    """Ask the Flink cluster's REST API, as its screen does."""
    with urllib.request.urlopen(FLINK + path, timeout=20) as answer:
        return json.loads(answer.read())


def fresh_start() -> None:
    """Cancel the lab's job, empty its topic, its checkpoints and its tables."""
    flink.cancel_all(f"marigold {LAB.name}")
    kafka_tools.reset(LAB)
    objectstore.forget(LAB)
    make_tables(STORE, LAB.schema, empty=True)
    print(f"Empty: topic {LAB.topic}, checkpoints {LAB.checkpoints()}, schema {LAB.schema}.")


def send(start=None, end=None, speed: float = 0) -> int:
    """Send the stream from `start` to `end` (datetimes). speed 0: as fast as possible."""
    sender = Sender(LAB, version=2)
    for t in stream.at_speed(speed, start, end) if speed else stream.in_order(start, end):
        sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
    sender.flush()
    return sender.sent


def table(rows: list[dict], columns: list[str] | None = None) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    return frame[columns] if columns else frame


def money(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def compare_now() -> dict:
    result = compare(tables.read_postgres(STORE, LAB.schema))
    print(three_counts(result))
    return result


def checkpoint_files() -> pd.DataFrame:
    """The files of the lab's checkpoints and savepoints in the object store, by folder."""
    rows = []
    for key in objectstore.objects(LAB.name + "/"):
        parts = key.split("/")
        rows.append(
            {
                "folder": "/".join(parts[1:4]) if len(parts) > 4 else "/".join(parts[1:-1]),
                "file": parts[-1],
            }
        )
    frame = pd.DataFrame(rows, columns=["folder", "file"])
    return frame.groupby("folder").size().rename("files").reset_index()


def run(command: str, show: int | None = None) -> None:
    """Run one command from this milestone's folder, and print what it prints."""
    print(f"$ {command}\n")
    done = subprocess.run(
        command.split(), cwd=MILESTONE_DIR, capture_output=True, text=True, timeout=1500
    )
    out = [
        line for line in (done.stdout + done.stderr).splitlines() if not line.startswith("WARNING")
    ]
    print("\n".join(out if show is None else out[:show]))
