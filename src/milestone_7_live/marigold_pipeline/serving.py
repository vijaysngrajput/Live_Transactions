"""The serving store: ClickHouse, a database built to scan many rows at once.

The Flink job writes every total to Postgres, as before, and to ClickHouse. The board reads the small,
pre-added table from Postgres; ClickHouse holds the same totals, and the raw events for the comparison.
This file makes the tables, and reads them.

    money_per_minute, wallet_balance   ReplacingMergeTree: for each key, the row with the newest version
    raw_events                         MergeTree: one row per transaction, for the comparison only
"""

import json
import urllib.parse
import urllib.request

from marigold_pipeline.config import CLICKHOUSE, Space

TABLES = (
    "CREATE DATABASE IF NOT EXISTS {db}",
    "CREATE TABLE IF NOT EXISTS {db}.money_per_minute (minute String, merchant_category String, payments UInt32, amount_cents Int64, version UInt64)"
    " ENGINE = ReplacingMergeTree(version) ORDER BY (minute, merchant_category)",
    "CREATE TABLE IF NOT EXISTS {db}.wallet_balance (wallet_id String, balance_cents Int64, transactions UInt32, version UInt64)"
    " ENGINE = ReplacingMergeTree(version) ORDER BY wallet_id",
    "CREATE TABLE IF NOT EXISTS {db}.raw_events (transaction_id String, wallet_id String, kind String, amount_cents Int64, merchant_category String, minute String)"
    " ENGINE = MergeTree ORDER BY (minute, merchant_category)",
)


def query(sql: str, data: bytes | None = None) -> str:
    # POST, always: ClickHouse reads a GET over HTTP as read-only. An empty body still says its length.
    url = CLICKHOUSE + "/?query=" + urllib.parse.quote(sql)
    request = urllib.request.Request(url, data=data or b"", method="POST")
    with urllib.request.urlopen(request, timeout=60) as answer:
        return answer.read().decode()


def is_up() -> bool:
    try:
        return query("SELECT 1").strip() == "1"
    except Exception:  # noqa: BLE001
        return False


def make_tables(space: Space, empty: bool = False) -> None:
    if empty:
        query(f"DROP DATABASE IF EXISTS {space.schema}")
    for sql in TABLES:
        query(sql.format(db=space.schema))


def rows(sql: str) -> list[dict]:
    return [json.loads(line) for line in query(sql + " FORMAT JSONEachRow").splitlines() if line]


def read(space: Space) -> dict:
    """The two tables, one row per key (FINAL), as the compare script reads Postgres."""
    from compare import tables

    query("SYSTEM FLUSH ASYNC INSERT QUEUE")
    minutes = rows(
        f"SELECT minute, merchant_category, payments, amount_cents FROM {space.schema}.money_per_minute FINAL"
    )
    wallets = rows(
        f"SELECT wallet_id, balance_cents, transactions FROM {space.schema}.wallet_balance FINAL"
    )
    return tables.from_rows(
        [
            (r["minute"], r["merchant_category"], int(r["payments"]), int(r["amount_cents"]))
            for r in minutes
        ],
        [(r["wallet_id"], int(r["balance_cents"]), int(r["transactions"])) for r in wallets],
    )
