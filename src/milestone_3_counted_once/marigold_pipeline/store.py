"""The store: the tables the dashboard reads, in Postgres, and the ids already counted.

    money_per_minute   payments only: how many, and how much, per minute and merchant category
    wallet_balance     every wallet: its balance, how many transactions made it, its lowest balance
    counted            new: every transaction_id that has been counted, and when

`count` now asks "have I counted this transaction before?" It writes the id and the two
tables in one Postgres transaction. So the id and the money change together, or neither does.
A message that arrives again, after a crash, a rebalance, a retry, or because the app sent it
twice, finds its id already there, and changes nothing. That is an idempotent consumer.

`Store(..., once=False)` is milestone 2's store: it only adds. The lab uses it to show the
difference on the same drill.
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
CREATE TABLE IF NOT EXISTS "{schema}".counted (
    transaction_id TEXT        PRIMARY KEY,
    counted_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

REMEMBER = 'INSERT INTO "{schema}".counted (transaction_id) VALUES (%s) ON CONFLICT DO NOTHING'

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
    """Create the schema and its three tables. With `empty`, start them again from nothing."""
    with psycopg.connect(dsn, autocommit=True) as db:
        if empty:
            db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        db.execute(TABLES.format(schema=schema))


class Store:
    def __init__(self, dsn: str, schema: str, once: bool = True):
        self.dsn, self.once = dsn, once
        self.remember = REMEMBER.format(schema=schema)
        self.minute, self.wallet = ADD_TO_MINUTE.format(schema=schema), ADD_TO_WALLET.format(schema=schema)
        self.db = None  # connected on first use, inside the reader's retry: a reader may start while the store is down

    def reconnect(self) -> None:
        """Forget the connection after the store did not answer. The next count opens a new one."""
        self.close()
        self.db = None

    def count(self, event: dict, cents: int) -> bool:
        """Add one transaction, once. Returns False when its id was counted before, and nothing changed."""
        try:
            if self.db is None or self.db.closed:
                self.db = psycopg.connect(self.dsn, connect_timeout=3)
            if self.once and self.db.execute(self.remember, (event["transaction_id"],)).rowcount == 0:
                self.db.rollback()
                return False
            minute = event["sent_time"][:16]  # still the minute the message reached us: milestone 5
            if event["kind"] == "payment":
                self.db.execute(self.minute, (minute, event["merchant_category"], cents))
            change = -cents if event["kind"] == "payment" else cents
            self.db.execute(self.wallet, (event["wallet_id"], change, change))
            self.db.commit()
            return True
        except psycopg.Error:
            if self.db is not None and not self.db.closed:
                try:
                    self.db.rollback()
                except psycopg.Error:
                    pass
            raise

    def close(self) -> None:
        try:
            if self.db is not None:
                self.db.close()
        except psycopg.Error:
            pass


def below_zero(dsn: str, schema: str) -> dict[str, int]:
    """Every wallet the store has seen below zero, with its lowest balance in cents."""
    with psycopg.connect(dsn) as db:
        rows = db.execute(
            f'SELECT wallet_id, lowest_cents FROM "{schema}".wallet_balance WHERE lowest_cents < 0 ORDER BY 1'
        ).fetchall()
    return dict(rows)
