"""The store: the tables the dashboard reads, in Postgres. The Flink job writes them; this file makes them.

    money_per_minute    the minute a payment happened, and its category: how many, how much
    wallet_balance      every wallet: its balance, how many transactions made it, its lowest balance
    late_events         every payment that was older than the watermark when it arrived: kept, and counted
    corrected_clocks    every event whose phone clock was wrong: counted at the time it was sent
    spend_alerts        every wallet that spent more than the limit inside the window
    health              what the monitor saw, every few seconds: lag, freshness, the dead-letter count, late events
    counted_at          for the freshness measurement only: when each payment reached the store

Every write of the job sets a row to its total. Done twice, after a restore from a checkpoint,
it changes nothing.
"""

import psycopg

TABLES = """
CREATE SCHEMA IF NOT EXISTS "{schema}";
CREATE TABLE IF NOT EXISTS "{schema}".money_per_minute (
    minute            TEXT    NOT NULL,   -- 2026-11-27T12:07, the minute the payment happened
    merchant_category TEXT    NOT NULL,
    payments          INTEGER NOT NULL,
    amount_cents      BIGINT  NOT NULL,
    closed_at_ms      BIGINT,             -- when the watermark passed the minute: from then on, a payment of it is late
    updated_at_ms     BIGINT,             -- when the job last set the row: how fresh the newest minute is
    newest_sent_ms    BIGINT,             -- the newest message counted in it, by the time it was sent: how far behind the job is
    PRIMARY KEY (minute, merchant_category)
);
CREATE TABLE IF NOT EXISTS "{schema}".wallet_balance (
    wallet_id     TEXT    PRIMARY KEY,
    balance_cents BIGINT  NOT NULL,
    transactions  INTEGER NOT NULL,
    lowest_cents  BIGINT  NOT NULL
);
CREATE TABLE IF NOT EXISTS "{schema}".late_events (transaction_id TEXT PRIMARY KEY, what TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS "{schema}".corrected_clocks (transaction_id TEXT PRIMARY KEY, what TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS "{schema}".spend_alerts (transaction_id TEXT PRIMARY KEY, what TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS "{schema}".health (
    at_ms BIGINT PRIMARY KEY, lag INTEGER NOT NULL, fresh_seconds DOUBLE PRECISION, behind_seconds DOUBLE PRECISION, set_aside INTEGER NOT NULL, late INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS "{schema}".counted_at (transaction_id TEXT PRIMARY KEY, at_ms BIGINT NOT NULL);
"""


def make_tables(dsn: str, schema: str, empty: bool = False) -> None:
    with psycopg.connect(dsn, autocommit=True) as db:
        if empty:
            db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        db.execute(TABLES.format(schema=schema))


def below_zero(dsn: str, schema: str) -> dict[str, int]:
    """Every wallet the store has seen below zero, with its lowest balance in cents."""
    with psycopg.connect(dsn) as db:
        rows = db.execute(
            f'SELECT wallet_id, lowest_cents FROM "{schema}".wallet_balance WHERE lowest_cents < 0 ORDER BY 1'
        ).fetchall()
    return dict(rows)


def recorded(dsn: str, schema: str, table: str) -> list[dict]:
    """The rows of a side output's table: late_events or corrected_clocks."""
    import json

    with psycopg.connect(dsn) as db:
        return [
            json.loads(what)
            for (what,) in db.execute(
                f'SELECT what FROM "{schema}".{table} ORDER BY transaction_id'
            ).fetchall()
        ]


def closed_minutes(dsn: str, schema: str) -> dict[str, int]:
    """Every minute the watermark has passed, and when it did (milliseconds, the computer's clock)."""
    with psycopg.connect(dsn) as db:
        rows = db.execute(
            f'SELECT minute, min(closed_at_ms) FROM "{schema}".money_per_minute WHERE closed_at_ms IS NOT NULL GROUP BY 1'
        ).fetchall()
    return dict(rows)


def counted(dsn: str, schema: str) -> int:
    with psycopg.connect(dsn) as db:
        found = db.execute(
            f'SELECT coalesce(sum(transactions), 0) FROM "{schema}".wallet_balance'
        ).fetchone()[0]
    return int(found)


def payments_counted(dsn: str, schema: str) -> int:
    """Payments in money per minute: another operator than the wallets', and on a sale day the slower one."""
    with psycopg.connect(dsn) as db:
        found = db.execute(
            f'SELECT coalesce(sum(payments), 0) FROM "{schema}".money_per_minute'
        ).fetchone()[0]
    return int(found)
