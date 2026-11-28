"""The store adds one transaction to the two tables. It only ever adds."""

from compare import tables
from marigold_pipeline.store import Store, to_cents
from tests.conftest import message


def test_an_amount_becomes_whole_cents_with_no_float():
    assert [to_cents(a) for a in ("18.40", "0.05", "200.00", "7", "3.5")] == [1840, 5, 20000, 700, 350]


def test_a_payment_goes_into_its_minute_and_out_of_its_wallet(where):
    store = Store(where.database)
    store.count(message(kind="top_up", amount="50.00", transaction_id="W001-0001"))
    store.count(message(kind="payment", amount="18.40", transaction_id="W001-0002"))
    made = tables.read_sqlite(where.database)
    assert made["money_per_minute"] == {("2026-11-27T12:07", "cafe"): {"payments": 1, "amount_cents": 1840}}
    assert made["wallet_balance"] == {"W001": {"balance_cents": 3160, "transactions": 2}}


def test_a_top_up_and_a_refund_add_money_and_are_in_no_minute(where):
    store = Store(where.database)
    store.count(message(kind="top_up", amount="20.00"))
    store.count(message(kind="refund", amount="3.75", transaction_id="W001-0002"))
    made = tables.read_sqlite(where.database)
    assert made["money_per_minute"] == {}
    assert made["wallet_balance"]["W001"] == {"balance_cents": 2375, "transactions": 2}


def test_the_minute_is_the_minute_the_message_reached_us(where):
    late = message(sent="2026-11-27T12:18:21.300")
    late["event_time"] = "2026-11-27T12:14:40.000"
    Store(where.database).count(late)
    assert list(tables.read_sqlite(where.database)["money_per_minute"]) == [("2026-11-27T12:18", "cafe")]


def test_the_same_transaction_twice_is_counted_twice(where):
    """The fault this milestone ends with. The store does not ask if it has seen an id before."""
    store = Store(where.database)
    store.count(message())
    store.count(message())
    made = tables.read_sqlite(where.database)
    assert made["money_per_minute"][("2026-11-27T12:07", "cafe")] == {"payments": 2, "amount_cents": 3680}
    assert made["wallet_balance"]["W001"] == {"balance_cents": -3680, "transactions": 2}
