"""Read the two dashboard tables from a store, into plain dictionaries.

Every milestone fills the same two tables, with the same columns:

    money_per_minute   minute, merchant_category, payments, amount_cents
    wallet_balance     wallet_id, balance_cents, transactions

Milestone 1 keeps them in SQLite, a database in one file. A later milestone adds a reader
here for its own store. The compare script itself never changes.
"""

import sqlite3
from pathlib import Path


def empty() -> dict:
    return {"money_per_minute": {}, "wallet_balance": {}}


def from_rows(minute_rows, wallet_rows) -> dict:
    """Build the two tables from rows, in the order of the columns above."""
    return {
        "money_per_minute": {
            (minute, category): {"payments": int(payments), "amount_cents": int(cents)}
            for minute, category, payments, cents in minute_rows
        },
        "wallet_balance": {
            wallet: {"balance_cents": int(cents), "transactions": int(count)}
            for wallet, cents, count in wallet_rows
        },
    }


def read_sqlite(path: str | Path) -> dict:
    """The two tables of a SQLite file. A file or a table that is not there yet reads as empty."""
    if not Path(path).exists():
        return empty()
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return from_rows(
            db.execute("SELECT minute, merchant_category, payments, amount_cents FROM money_per_minute"),
            db.execute("SELECT wallet_id, balance_cents, transactions FROM wallet_balance"),
        )
    except sqlite3.OperationalError:
        return empty()
    finally:
        db.close()
