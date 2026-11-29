"""The store: the two small tables the dashboard reads. From this milestone it is Postgres.

    money_per_minute   payments only: how many, and how much, per minute and merchant category
    wallet_balance     every wallet: its balance, how many transactions made it, and the
                       lowest balance it ever had

`lowest_cents` is new. A wallet is never below zero in real life. If the store has seen it
below zero, the transactions reached us in the wrong order.

`count` still only adds. It still does not ask "have I seen this transaction before?".
"""

import psycopg

TABLES = """
CREATE SCHEMA IF NOT EXISTS "{schema}";
CREATE TABLE IF NOT EXISTS "{schema}".money_per_minute (
    minute            TEXT    NOT NULL,   -- 2026-11-27T12:07
    merchant_category TEXT    NOT NULL,
    payments          INTEGER NOT NULL,
    amount_cents      BIGINT  NOT NULL,
    PRIMARY KEY (minute, merchant_category)
);
CREATE TABLE IF NOT EXISTS "{schema}".wallet_balance (
    wallet_id     TEXT    PRIMARY KEY,
    balance_cents BIGINT  NOT NULL,
    transactions  INTEGER NOT NULL,
    lowest_cents  BIGINT  NOT NULL
);
"""

ADD_TO_MINUTE = """
INSERT INTO "{schema}".money_per_minute AS m (minute, merchant_category, payments, amount_cents)
VALUES (%s, %s, 1, %s)
ON CONFLICT (minute, merchant_category)
DO UPDATE SET payments = m.payments + 1, amount_cents = m.amount_cents + excluded.amount_cents
"""

ADD_TO_WALLET = """
INSERT INTO "{schema}".wallet_balance AS w (wallet_id, balance_cents, transactions, lowest_cents)
VALUES (%s, %s, 1, LEAST(0, %s))
ON CONFLICT (wallet_id)
DO UPDATE SET balance_cents = w.balance_cents + excluded.balance_cents,
              transactions = w.transactions + 1,
              lowest_cents = LEAST(w.lowest_cents, w.balance_cents + excluded.balance_cents)
"""


def to_cents(amount: str) -> int:
    """The `amount` of a message, "18.40", as whole cents: 1840. No floats."""
    dollars, _, cents = amount.partition(".")
    return int(dollars) * 100 + int((cents + "00")[:2])


def make_tables(dsn: str, schema: str, empty: bool = False) -> None:
    """Create the schema and its two tables. With `empty`, start them again from nothing."""
    with psycopg.connect(dsn, autocommit=True) as db:
        if empty:
            db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        db.execute(TABLES.format(schema=schema))


class Store:
    def __init__(self, dsn: str, schema: str):
        self.db = psycopg.connect(dsn)
        self.minute, self.wallet = ADD_TO_MINUTE.format(schema=schema), ADD_TO_WALLET.format(schema=schema)

    def count(self, event: dict) -> None:
        """Add one transaction to the tables. Both tables change together, or neither does."""
        cents = to_cents(event["amount"])
        minute = event["sent_time"][:16]  # still the minute the message reached us
        if event["kind"] == "payment":
            self.db.execute(self.minute, (minute, event["merchant_category"], cents))
        change = -cents if event["kind"] == "payment" else cents
        self.db.execute(self.wallet, (event["wallet_id"], change, change))
        self.db.commit()

    def close(self) -> None:
        self.db.close()


def below_zero(dsn: str, schema: str) -> dict[str, int]:
    """Every wallet the store has seen below zero, with its lowest balance in cents."""
    with psycopg.connect(dsn) as db:
        rows = db.execute(
            f'SELECT wallet_id, lowest_cents FROM "{schema}".wallet_balance WHERE lowest_cents < 0 ORDER BY 1'
        ).fetchall()
    return dict(rows)
