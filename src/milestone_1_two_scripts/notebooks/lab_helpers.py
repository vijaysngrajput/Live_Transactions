"""Small helpers for the milestone 1 lab.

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
from generator.generate import lines as stream_lines  # noqa: E402
from marigold_pipeline.config import Paths  # noqa: E402

# Everything the lab makes goes here. It is not your own run (data/m1), and you can delete it.
LAB = Paths(PROJECT_DIR / "data" / "m1_lab")
PORT = 8047  # the lab's own port for the direct link

pd.set_option("display.max_rows", 60)
pd.set_option("display.width", 160)
pd.set_option("display.max_colwidth", 60)


# ---- The stream -------------------------------------------------------------


def events(start: str = "11:30", end: str = "13:00") -> list[dict]:
    """The messages sent from `start` up to `end`, as dictionaries, in the order they were sent."""
    day = "2026-11-27T"
    return [
        e for e in map(json.loads, stream_lines())
        if day + start <= e["sent_time"] < day + end
    ]  # fmt: skip


def table(rows: list[dict], columns: list[str] | None = None) -> pd.DataFrame:
    """Show a list of dictionaries as a table."""
    frame = pd.DataFrame(rows)
    return frame[columns] if columns else frame


# ---- The store and the dashboard -------------------------------------------


def money(cents: int) -> str:
    """Whole cents as dollars: 1840 becomes $18.40."""
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def fresh_start() -> None:
    """Empty the lab's folder: no events file, no place, no tables."""
    LAB.reset()
    print("The lab's folder is empty: no events file, no saved place, no tables.")


def counted() -> int:
    """How many transactions the store has counted, from wallet_balance."""
    wallets = tables.read_sqlite(LAB.database)["wallet_balance"]
    return sum(w["transactions"] for w in wallets.values())


def minute(when: str) -> pd.DataFrame:
    """One minute of money_per_minute: the dashboard beside the answer key."""
    made, key = tables.read_sqlite(LAB.database)["money_per_minute"], load_key()["money_per_minute"]
    cells = sorted({c for c in (*made, *key) if c[0].endswith(when)})
    nothing = {"payments": 0, "amount_cents": 0}

    def text(row: dict) -> str:
        return f"{row['payments']} payment{'' if row['payments'] == 1 else 's'}, {money(row['amount_cents'])}"

    return pd.DataFrame(
        [
            {
                "minute": when,
                "merchant_category": category,
                "dashboard": text(made.get((m, category), nothing)),
                "answer key": text(key.get((m, category), nothing)),
            }
            for m, category in cells
        ]
    )


def wallet(wallet_id: str) -> None:
    """One wallet: the dashboard beside the answer key."""
    none = {"balance_cents": 0, "transactions": 0}
    made = tables.read_sqlite(LAB.database)["wallet_balance"].get(wallet_id, none)
    key = load_key()["wallet_balance"].get(wallet_id, none)
    print(f"wallet {wallet_id}   dashboard: {made['transactions']} transactions, {money(made['balance_cents'])}"
          f"   answer key: {key['transactions']} transactions, {money(key['balance_cents'])}")


def compare_now() -> dict:
    """Hold the lab's tables against the answer key, and print the three counts."""
    result = compare(tables.read_sqlite(LAB.database))
    print(three_counts(result))
    return result


# ---- Commands and programs --------------------------------------------------


def run(command: str) -> None:
    """Run one command from this milestone's folder, and print what it prints.

    It is the same command you would type in a terminal.
    """
    print(f"$ {command}\n")
    done = subprocess.run(command.split(), cwd=MILESTONE_DIR, capture_output=True, text=True, timeout=300)
    print(done.stdout + done.stderr)


def start_reader(*options: str) -> subprocess.Popen:
    """Start the reader as its own program, as in a second terminal. Stop it with stop_reader."""
    command = [sys.executable, "-m", "marigold_pipeline", "--data", str(LAB.folder), "read", *options]
    process = subprocess.Popen(command, cwd=MILESTONE_DIR, stdout=subprocess.PIPE, text=True)
    print(process.stdout.readline().strip())
    return process


def stop_reader(process: subprocess.Popen) -> None:
    process.terminate()
    process.wait(timeout=10)
    time.sleep(0.2)
    print("reader: stopped.")


# ---- Small things -----------------------------------------------------------


def show_doc(name: str, heading: str) -> None:
    """Show one section of a design document."""
    text = (MILESTONE_DIR / "docs" / name).read_text()
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", text, re.M | re.S)
    if not match:
        raise ValueError(f"There is no section '{heading}' in {name}")
    display(Markdown(f"**From `docs/{name}`, section {heading}**\n\n{match.group(1).strip()}"))


def save_result(name: str, value) -> None:
    """Keep a result, so a later notebook and a test can read it."""
    RESULTS_DIR.mkdir(exist_ok=True)
    path = RESULTS_DIR / f"{name}.json"
    path.write_text(json.dumps(value, indent=2) + "\n")
    print(f"Saved {path.relative_to(MILESTONE_DIR)}")


def load_result(name: str):
    path = RESULTS_DIR / f"{name}.json"
    if not path.exists():
        raise FileNotFoundError(f"Run the earlier notebooks first: {path.name} is not there yet.")
    return json.loads(path.read_text())
