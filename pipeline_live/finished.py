"""The finished logic, in plain Python: a look ahead at where the seven milestones end.

The finished pipeline of this project uses Kafka and Flink, and needs Docker. This file is
not that pipeline. It is the same three rules in about sixty lines, so that the two-minute
run and the live page can show the right numbers on any laptop.

The three rules, and the milestone that teaches each:

1. **The same transaction twice changes nothing.** The reader keeps every transaction_id it
   has counted, and skips one it has seen. (Milestone 3: the idempotent consumer.)
2. **The count and the place are saved together.** They are in one database, and they change
   in one database transaction. A crash leaves both, or neither. (Milestone 3.)
3. **A payment belongs to the minute it happened in.** The reader uses `event_time`, not the
   time of arrival. A phone cannot send a payment before it happened, so an `event_time`
   later than `sent_time` is not trusted. (Milestones 5 and 6.)
"""

import json
import sqlite3
from collections.abc import Callable
from pathlib import Path

from compare import tables
from compare.compare import compare
from drills.plan import NO_DRILL, Drill
from generator import play as stream

TABLES = """
CREATE TABLE IF NOT EXISTS money_per_minute (
    minute TEXT NOT NULL, merchant_category TEXT NOT NULL,
    payments INTEGER NOT NULL, amount_cents INTEGER NOT NULL,
    PRIMARY KEY (minute, merchant_category)
);
CREATE TABLE IF NOT EXISTS wallet_balance (
    wallet_id TEXT PRIMARY KEY, balance_cents INTEGER NOT NULL, transactions INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS counted (transaction_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS place (reader TEXT PRIMARY KEY, bytes INTEGER NOT NULL);
"""


class ReaderCrashed(Exception):
    pass


def nothing(*args, **details) -> None:
    pass


def to_cents(amount: str) -> int:
    dollars, _, cents = amount.partition(".")
    return int(dollars) * 100 + int((cents + "00")[:2])


class FinishedReader:
    def __init__(self, folder: Path, between: Callable = nothing, watch: Callable = nothing):
        self.events_file = folder / "events.log"
        self.between, self.watch = between, watch
        self.db = sqlite3.connect(folder / "dashboard.db", isolation_level=None)
        self.db.executescript(TABLES)
        row = self.db.execute("SELECT bytes FROM place WHERE reader = 'reader'").fetchone()
        self.place = row[0] if row else 0

    def read_new(self) -> int:
        done = 0
        if not self.events_file.exists():
            return 0
        with open(self.events_file, "rb") as f:
            f.seek(self.place)
            for raw in f:
                if not raw.endswith(b"\n"):
                    break
                self._one(json.loads(raw), self.place + len(raw))
                done += 1
        return done

    def _one(self, event: dict, next_place: int) -> None:
        cents = to_cents(event["amount"])
        happened = min(event["event_time"], event["sent_time"])  # rule 3
        self.db.execute("BEGIN")
        try:
            new = self.db.execute(
                "INSERT OR IGNORE INTO counted VALUES (?)", (event["transaction_id"],)
            ).rowcount  # rule 1: 0 means we have counted this one before
            if new:
                if event["kind"] == "payment":
                    self.db.execute(
                        "INSERT INTO money_per_minute VALUES (?, ?, 1, ?) "
                        "ON CONFLICT (minute, merchant_category) DO UPDATE SET "
                        "payments = payments + 1, amount_cents = amount_cents + excluded.amount_cents",
                        (happened[:16], event["merchant_category"], cents),
                    )
                self.db.execute(
                    "INSERT INTO wallet_balance VALUES (?, ?, 1) ON CONFLICT (wallet_id) DO UPDATE SET "
                    "balance_cents = balance_cents + excluded.balance_cents, transactions = transactions + 1",
                    (event["wallet_id"], -cents if event["kind"] == "payment" else cents),
                )
            self.between(event)  # a crash here undoes everything above: nothing was committed
            self.db.execute(
                "INSERT INTO place VALUES ('reader', ?) ON CONFLICT (reader) DO UPDATE SET bytes = excluded.bytes",
                (next_place,),
            )
            self.db.execute("COMMIT")  # rule 2: the count and the place, together
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        self.place = next_place
        if new:
            self.watch("counted", event=event)

    def behind(self) -> int:
        if not self.events_file.exists():
            return 0
        with open(self.events_file, "rb") as f:
            f.seek(self.place)
            return sum(1 for raw in f if raw.endswith(b"\n"))

    def close(self) -> None:
        self.db.close()


def play(drills: tuple[Drill, ...] = (NO_DRILL,), folder: str | Path = "data/finished") -> dict:
    """Play the whole stream through the finished logic, with every drill at once."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    for name in ("events.log", "dashboard.db"):
        (folder / name).unlink(missing_ok=True)
    crash_on = {i for d in drills for i in d.crash_on}
    crashed: set[str] = set()
    counts = {"crashes": 0, "starts": 0}

    def between(event: dict) -> None:
        if event["transaction_id"] in crash_on and event["transaction_id"] not in crashed:
            crashed.add(event["transaction_id"])
            raise ReaderCrashed(event["transaction_id"])

    def start() -> FinishedReader:
        counts["starts"] += 1
        return FinishedReader(folder, between)

    def read(reader: FinishedReader) -> FinishedReader:
        while True:
            try:
                reader.read_new()
                return reader
            except ReaderCrashed:
                counts["crashes"] += 1
                reader.close()
                reader = start()

    reader, running = start(), True
    for message in stream.in_order():
        down = any(d.reader_is_down(message.sent_time) for d in drills)
        if running and down:
            reader.close()
            running = False
        elif not running and not down:
            reader, running = read(start()), True
        with open(folder / "events.log", "a", encoding="utf-8") as f:
            f.write(message.line() + "\n")
        if running:
            reader = read(reader)
    if not running:
        reader = read(start())
    reader.close()
    return {**counts, "result": compare(tables.read_sqlite(folder / "dashboard.db"))}
