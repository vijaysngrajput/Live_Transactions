"""The compare script must count exactly what a reader did wrong.

These tests do not use any pipeline. They build the two dashboard tables from a list that
says, for every transaction, how many times it was counted and in which minute. So the
right answer is known before the compare script is asked.
"""

from compare import tables
from compare.compare import compare, load_key, report, three_counts
from generator import cases
from generator.catalog import minute_text
from generator.generate import transactions


def dashboard(times=lambda t: 1, minute=lambda t: minute_text(t.happened_at), cents=lambda t: t.amount_cents):
    """The tables a reader would make if it counted each transaction `times` times, in `minute`."""
    made = tables.empty()
    for t in transactions():
        for _ in range(times(t)):
            if t.kind == "payment":
                cell = made["money_per_minute"].setdefault(
                    (minute(t), t.merchant_category), {"payments": 0, "amount_cents": 0}
                )
                cell["payments"] += 1
                cell["amount_cents"] += cents(t)
            wallet = made["wallet_balance"].setdefault(t.wallet_id, {"balance_cents": 0, "transactions": 0})
            wallet["balance_cents"] += -cents(t) if t.kind == "payment" else cents(t)
            wallet["transactions"] += 1
    return made


def arrival(t):
    return minute_text(t.sent_time)


def test_every_transaction_once_in_its_own_minute_equals_the_key():
    result = compare(dashboard())
    assert result["equal"] and three_counts(result) == "lost 0 · counted twice 0 · wrong minute 0"
    assert "The dashboard equals the answer key." in report(result)


def test_an_empty_dashboard_has_lost_everything():
    result = compare(tables.empty())
    assert (result["lost"], result["doubled"], result["wrong_minute"]) == (1561, 0, 0)
    assert result["money_per_minute"]["lost"] == 1152


def test_the_minute_of_arrival_puts_five_payments_in_the_wrong_minute():
    result = compare(dashboard(minute=arrival))
    assert (result["lost"], result["doubled"], result["wrong_minute"]) == (0, 0, 5)
    assert result["wallet_balance"]["differ"] == 0  # a balance does not care about minutes


def test_the_four_transactions_of_the_ten_seconds_are_counted_as_lost():
    gone = {t.transaction_id for t in cases.sent_while_the_reader_is_down()}
    result = compare(dashboard(times=lambda t: 0 if t.transaction_id in gone else 1, minute=arrival))
    assert (result["lost"], result["doubled"], result["wrong_minute"]) == (4, 0, 5)
    assert result["money_per_minute"]["lost"] == 3  # one of the four is a top-up


def test_the_three_crashes_are_counted_as_doubled_or_as_lost():
    hit = {t.transaction_id for t in cases.crash_transactions()}
    twice = compare(dashboard(times=lambda t: 2 if t.transaction_id in hit else 1, minute=arrival))
    assert (twice["lost"], twice["doubled"], twice["wrong_minute"]) == (0, 3, 5)
    never = compare(dashboard(times=lambda t: 0 if t.transaction_id in hit else 1, minute=arrival))
    assert (never["lost"], never["doubled"], never["wrong_minute"]) == (3, 0, 5)


def test_a_late_payment_counted_twice_is_one_doubled_and_one_wrong_minute():
    late = cases.late_payments()[0].transaction_id
    result = compare(dashboard(times=lambda t: 2 if t.transaction_id == late else 1, minute=arrival))
    assert (result["lost"], result["doubled"], result["wrong_minute"]) == (0, 1, 5)


def test_a_right_count_with_wrong_money_is_reported_apart():
    result = compare(dashboard(cents=lambda t: t.amount_cents * 100))
    assert (result["lost"], result["doubled"], result["wrong_minute"]) == (0, 0, 0)
    assert not result["equal"]
    assert result["money_per_minute"]["right_count_wrong_amount"] == 394
    assert "right count, wrong money" in report(result)


def test_a_run_that_loses_and_doubles_says_so():
    all_of_them = transactions()
    gone, twice = all_of_them[10].transaction_id, all_of_them[900].transaction_id
    result = compare(
        dashboard(times=lambda t: 0 if t.transaction_id == gone else 2 if t.transaction_id == twice else 1)
    )
    assert (result["wallet_balance"]["lost"], result["wallet_balance"]["doubled"]) == (1, 1)
    assert result["both_lost_and_doubled"] and "trust the wallets" in report(result)


def test_a_store_that_is_not_there_reads_as_empty(tmp_path):
    assert tables.read_sqlite(tmp_path / "no_such.db") == tables.empty()


def test_the_key_has_every_minute_with_a_payment_and_every_wallet():
    key = load_key()
    assert len(key["money_per_minute"]) == 394 and len(key["wallet_balance"]) == 120
