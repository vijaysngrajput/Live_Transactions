"""The store counts a transaction once: the id and the money change together, or neither does."""

import psycopg
import pytest

from marigold_pipeline.config import STORE
from marigold_pipeline.store import Store, to_cents
from tests.conftest import message


def tables(schema: str) -> tuple:
    with psycopg.connect(STORE) as db:
        wallet = db.execute(f'SELECT balance_cents, transactions FROM "{schema}".wallet_balance').fetchall()
        minute = db.execute(f'SELECT payments, amount_cents FROM "{schema}".money_per_minute').fetchall()
        ids = db.execute(f'SELECT count(*) FROM "{schema}".counted').fetchone()[0]
    return wallet, minute, ids


@pytest.mark.needs_nothing
def test_amounts_are_whole_cents():
    assert [to_cents(a) for a in ("18.40", "0.05", "200.00", "7")] == [1840, 5, 20000, 700]


def test_the_same_id_twice_changes_nothing(where):
    store = Store(STORE, where.schema)
    event = message()
    assert store.count(event, 1840) is True
    assert store.count(event, 1840) is False
    store.close()
    assert tables(where.schema) == ([(-1840, 1)], [(1, 1840)], 1)


def test_milestone_2_s_store_counts_it_twice(where):
    store = Store(STORE, where.schema, once=False)
    event = message()
    assert store.count(event, 1840) and store.count(event, 1840)
    store.close()
    assert tables(where.schema) == ([(-3680, 2)], [(2, 3680)], 0)


def test_two_payments_with_two_ids_are_two_payments(where):
    store = Store(STORE, where.schema)
    assert store.count(message("W044-0001"), 450) and store.count(message("W044-0002"), 450)
    store.close()
    assert tables(where.schema)[2] == 2
