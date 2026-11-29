"""The store in Postgres: the same counting as before, and the lowest balance of every wallet."""

from compare import tables
from marigold_pipeline.config import STORE
from marigold_pipeline.store import Store, below_zero, to_cents
from tests.conftest import message


def test_an_amount_becomes_whole_cents_with_no_float():
    assert [to_cents(a) for a in ("18.40", "0.05", "200.00", "7")] == [1840, 5, 20000, 700]


def test_a_payment_goes_into_its_minute_and_out_of_its_wallet(where):
    store = Store(STORE, where.schema)
    store.count(message(kind="top_up", amount="50.00", transaction_id="W001-0001"))
    store.count(message(kind="payment", amount="18.40", transaction_id="W001-0002"))
    store.close()
    made = tables.read_postgres(STORE, where.schema)
    assert made["money_per_minute"] == {("2026-11-27T12:07", "cafe"): {"payments": 1, "amount_cents": 1840}}
    assert made["wallet_balance"] == {"W001": {"balance_cents": 3160, "transactions": 2}}
    assert below_zero(STORE, where.schema) == {}


def test_the_wrong_order_leaves_no_trace_in_the_balance_and_one_in_the_lowest(where):
    store = Store(STORE, where.schema)
    store.count(message(kind="top_up", amount="1.80", transaction_id="W090-0001"))
    store.count(message(kind="payment", amount="36.40", transaction_id="W090-0004"))  # before the top-up that paid for it
    store.count(message(kind="top_up", amount="50.00", transaction_id="W090-0003"))
    store.close()
    assert tables.read_postgres(STORE, where.schema)["wallet_balance"]["W090"]["balance_cents"] == 1540
    assert below_zero(STORE, where.schema) == {"W090": -3460}


def test_the_same_transaction_twice_is_still_counted_twice(where):
    store = Store(STORE, where.schema)
    store.count(message())
    store.count(message())
    store.close()
    assert tables.read_postgres(STORE, where.schema)["wallet_balance"]["W001"] == {"balance_cents": -3680, "transactions": 2}


def test_a_schema_that_is_not_there_reads_as_empty():
    assert tables.read_postgres(STORE, "no_such_schema") == tables.empty()
