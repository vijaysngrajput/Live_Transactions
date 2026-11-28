"""The store: the two small tables the dashboard reads.

    money_per_minute   payments only: how many, and how much, per minute and merchant category
    wallet_balance     every wallet: its balance, and how many transactions made it

It is SQLite, a database in one file. Python can use it with nothing to install.

`count` adds one transaction to the tables. It only ever adds. It does not ask "have I seen
this transaction before?". Remember that: it is why a transaction can be counted twice.
"""

import sqlite3
from pathlib import Path

TABLES = """
CREATE TABLE IF NOT EXISTS money_per_minute (
    minute            TEXT    NOT NULL,   -- 2026-11-27T12:07
    merchant_category TEXT    NOT NULL,
    payments          INTEGER NOT NULL,
    amount_cents      INTEGER NOT NULL,
    PRIMARY KEY (minute, merchant_category)
);
CREATE TABLE IF NOT EXISTS wallet_balance (
    wallet_id     TEXT    PRIMARY KEY,
    balance_cents INTEGER NOT NULL,
    transactions  INTEGER NOT NULL
);
"""

ADD_TO_MINUTE = """
INSERT INTO money_per_minute (minute, merchant_category, payments, amount_cents)
VALUES (?, ?, 1, ?)
ON CONFLICT (minute, merchant_category)
DO UPDATE SET payments = payments + 1, amount_cents = amount_cents + excluded.amount_cents
"""

ADD_TO_WALLET = """
INSERT INTO wallet_balance (wallet_id, balance_cents, transactions)
VALUES (?, ?, 1)
ON CONFLICT (wallet_id)
DO UPDATE SET balance_cents = balance_cents + excluded.balance_cents, transactions = transactions + 1
"""


def to_cents(amount: str) -> int:
    """The `amount` of a message, "18.40", as whole cents: 1840. No floats: money is counted, not measured."""
    dollars, _, cents = amount.partition(".")
    return int(dollars) * 100 + int((cents + "00")[:2])


class Store:
    def __init__(self, database: str | Path):
        Path(database).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(database, isolation_level=None)  # we say BEGIN and COMMIT ourselves
        self.db.executescript(TABLES)

    def count(self, event: dict) -> None:
        """Add one transaction to the tables. Both tables change together, or neither does."""
        cents = to_cents(event["amount"])
        # The minute is the minute the message reached us. The reader does not look at event_time.
        minute = event["sent_time"][:16]
        self.db.execute("BEGIN")
        if event["kind"] == "payment":
            self.db.execute(ADD_TO_MINUTE, (minute, event["merchant_category"], cents))
        change = -cents if event["kind"] == "payment" else cents  # a top-up and a refund add money
        self.db.execute(ADD_TO_WALLET, (event["wallet_id"], change))
        self.db.execute("COMMIT")

    def close(self) -> None:
        self.db.close()
