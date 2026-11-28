"""The whole stream through the two scripts, with each planted case of this milestone.

Every planted case has two tests: one where the fault is played and the number is wrong, and
one where the number equals the answer key. Case 2 is not fixed in this milestone, so its
second test proves the other thing this milestone claims: no order of the two lines fixes it.
"""

from compare import tables
from compare.compare import load_key
from drills import plan
from marigold_pipeline.pipeline import play


def counts(run) -> tuple[int, int, int]:
    return run.result["lost"], run.result["doubled"], run.result["wrong_minute"]


def test_two_scripts_on_a_quiet_day_count_every_transaction_once(where):
    run = play("direct", folder=where)
    assert (run.sent, run.counted, run.lost_at_the_door) == (1561, 1561, 0)
    assert counts(run) == (0, 0, 5)


def test_a_file_between_them_changes_nothing_on_a_quiet_day(where):
    run = play("file", "after", folder=where)
    assert (run.sent, run.counted, run.starts, run.crashes) == (1561, 1561, 1, 0)
    assert counts(run) == (0, 0, 5)


def test_the_same_run_twice_makes_the_same_tables(where):
    play("file", "after", plan.crash_the_reader(), where)
    first = tables.read_sqlite(where.database)
    play("file", "after", plan.crash_the_reader(), where)
    assert tables.read_sqlite(where.database) == first


# ---- Case 1: the reader is stopped for ten seconds


def test_case_1_the_fault_with_nothing_between_them_four_transactions_are_lost(where, planted_cases):
    run = play("direct", drill=plan.stop_the_reader(), folder=where)
    case = planted_cases[1]
    assert run.lost_at_the_door == case["wrong"]["lost"] == 4
    assert counts(run) == (4, 0, 5)
    made = tables.read_sqlite(where.database)
    for cell in case["wrong_minutes"]:
        row = made["money_per_minute"][(cell["minute"], cell["merchant_category"])]
        assert (row["payments"], row["amount_cents"]) == (cell["wrong_payments"], cell["wrong_amount_cents"])
    for wallet in case["wrong_wallets"]:
        got = made["wallet_balance"].get(wallet["wallet_id"], {"balance_cents": 0})["balance_cents"]
        assert got == wallet["wrong_balance_cents"] != wallet["right_balance_cents"]


def test_case_1_the_fix_with_a_file_between_them_nothing_is_lost(where, planted_cases):
    run = play("file", "after", plan.stop_the_reader(), where)
    assert counts(run) == (0, 0, 5) and run.starts == 2
    made, key = tables.read_sqlite(where.database), load_key()
    assert made["wallet_balance"] == key["wallet_balance"]
    for event in planted_cases[1]["events"]:
        assert made["wallet_balance"][event["transaction_id"][:4]] == key["wallet_balance"][event["transaction_id"][:4]]


def test_case_1_the_file_must_come_with_a_saved_place(where):
    """A reader that restarts with no saved place reads the file from the top, and counts it all again."""
    run = play("file", "never", plan.stop_the_reader(), where)
    assert run.result["doubled"] == 751 and run.result["lost"] == 0


# ---- Case 2: the reader crashes between writing and saving its place


def test_case_2_the_fault_count_then_save_counts_three_transactions_twice(where, planted_cases):
    run = play("file", "after", plan.crash_the_reader(), where)
    case = planted_cases[2]
    assert (run.crashes, run.starts, run.counted) == (3, 4, 1564)
    assert counts(run) == (0, 3, 5) and case["wrong"]["place_saved_after_counting"] == {"lost": 0, "doubled": 3}
    made = tables.read_sqlite(where.database)
    for wallet in case["wrong_wallets_when_doubled"]:
        assert made["wallet_balance"][wallet["wallet_id"]]["balance_cents"] == wallet["wrong_balance_cents"]
    for cell in case["wrong_minutes_when_doubled"]:
        row = made["money_per_minute"][(cell["minute"], cell["merchant_category"])]
        assert (row["payments"], row["amount_cents"]) == (cell["wrong_payments"], cell["wrong_amount_cents"])


def test_case_2_moving_the_line_does_not_fix_it_save_then_count_loses_three(where, planted_cases):
    run = play("file", "before", plan.crash_the_reader(), where)
    case = planted_cases[2]
    assert (run.crashes, run.counted) == (3, 1558)
    assert counts(run) == (3, 0, 5) and case["wrong"]["place_saved_before_counting"] == {"lost": 3, "doubled": 0}
    made = tables.read_sqlite(where.database)
    for wallet in case["wrong_wallets_when_lost"]:
        assert made["wallet_balance"][wallet["wallet_id"]]["balance_cents"] == wallet["wrong_balance_cents"]


def test_case_2_a_payment_counted_twice_takes_a_wallet_below_zero(where):
    play("file", "after", plan.crash_the_reader(), where)
    wallet = tables.read_sqlite(where.database)["wallet_balance"]["W106"]
    assert wallet == {"balance_cents": -496, "transactions": 16}
    assert load_key()["wallet_balance"]["W106"] == {"balance_cents": 1482, "transactions": 15}


# ---- Cases 10 and 11 are in the numbers already. This milestone does not explain them.


def test_the_two_offline_phones_put_five_payments_in_the_wrong_minute(where, planted_cases):
    run = play("file", "after", folder=where)
    late = planted_cases[10]["events"] + planted_cases[11]["events"]
    assert run.result["wrong_minute"] == len(late) == 5
    made = tables.read_sqlite(where.database)["money_per_minute"]
    for event in late:
        own_minute = (event["happened_at"][:16], event["merchant_category"])
        assert made.get(own_minute, {"payments": 0})["payments"] < load_key()["money_per_minute"][own_minute]["payments"]


def test_the_stream_can_be_stopped_early(where):
    from generator.planted import at

    run = play("file", "after", folder=where, until=at(11, 40))
    assert run.sent == run.counted == 98
