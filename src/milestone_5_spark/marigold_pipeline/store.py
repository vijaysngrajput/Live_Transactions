"""The store: the two tables the dashboard reads, in Postgres.

Milestone 3 added each transaction to the tables, once, and kept every id to know. Here Spark
keeps the sums in its own state, and writes the **totals** after each micro-batch: "minute 12:07,
cafe: 9 payments, $61.20". A write sets the row to that total. Write the same batch twice, after
a crash, and the row is the same. That is an idempotent write per batch. The store keeps no ids,
and is asked nothing while the job counts: one write per changed row, per batch.
"""

import psycopg

TABLES = """
CREATE SCHEMA IF NOT EXISTS "{schema}";
CREATE TABLE IF NOT EXISTS "{schema}".money_per_minute (
    minute            TEXT    NOT NULL,   -- 2026-11-27T12:07, the minute the payment happened
    merchant_category TEXT    NOT NULL,
    payments          INTEGER NOT NULL,
    amount_cents      BIGINT  NOT NULL,
    PRIMARY KEY (minute, merchant_category)
);
CREATE TABLE IF NOT EXISTS "{schema}".wallet_balance (
    wallet_id     TEXT    PRIMARY KEY,
    balance_cents BIGINT  NOT NULL,
    transactions  INTEGER NOT NULL
);
"""

SET_MINUTE = """
INSERT INTO "{schema}".money_per_minute (minute, merchant_category, payments, amount_cents) VALUES (%s, %s, %s, %s)
ON CONFLICT (minute, merchant_category) DO UPDATE SET payments = excluded.payments, amount_cents = excluded.amount_cents
"""
SET_WALLET = """
INSERT INTO "{schema}".wallet_balance (wallet_id, balance_cents, transactions) VALUES (%s, %s, %s)
ON CONFLICT (wallet_id) DO UPDATE SET balance_cents = excluded.balance_cents, transactions = excluded.transactions
"""


def make_tables(dsn: str, schema: str, empty: bool = False) -> None:
    with psycopg.connect(dsn, autocommit=True) as db:
        if empty:
            db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        db.execute(TABLES.format(schema=schema))


def write_minutes(dsn: str, schema: str, rows: list[tuple]) -> None:
    """Set each (minute, category) row to its total. One store transaction per batch."""
    with psycopg.connect(dsn) as db:
        db.cursor().executemany(SET_MINUTE.format(schema=schema), rows)


def write_wallets(dsn: str, schema: str, rows: list[tuple]) -> None:
    with psycopg.connect(dsn) as db:
        db.cursor().executemany(SET_WALLET.format(schema=schema), rows)
