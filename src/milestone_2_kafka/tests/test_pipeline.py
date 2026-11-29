"""The whole stream through Kafka, with each planted case of this milestone.

Every planted case has two tests. Case 3 is fixed here: one test for the fault, one for the
fix. Cases 2, 4, 5 and 6 are seen here and fixed in milestone 3: each has one test for the
fault, and the numbers must equal answer_key/planted_cases.json.
"""

from compare.compare import load_key
from drills import plan
from marigold_pipeline.pipeline import play


def counts(run) -> tuple[int, int]:
    return run.result["lost"], run.result["doubled"]


def test_a_quiet_day_counts_everything_and_the_resent_payment_twice(where, planted_cases):
    run = play(where=where)
    assert (run.sent, run.counted, run.crashes, run.starts) == (1562, 1562, 0, 3)
    assert counts(run) == (0, 1) and run.result["wrong_minute"] == 5
    case = planted_cases[4]
    assert case["wrong"]["doubled"] == 1 and case["events"][0]["transaction_id"] == "W011-0004"
    assert run.below_zero == {case["wrong"]["wallet_id"]: case["wrong"]["lowest_balance_cents"]}


def test_without_the_resent_payment_the_dashboard_equals_the_key_but_for_the_minutes(where):
    run = play(extras=(), where=where)
    assert counts(run) == (0, 0) and run.below_zero == {}
    assert run.result["wallet_balance"]["differ"] == 0


# ---- Case 3: a top-up and a payment for one wallet arrive in the wrong order


def test_case_3_the_fault_with_no_key_a_wallet_goes_below_zero(where, planted_cases):
    run = play(keyed=False, drill=plan.stop_one_reader(), where=where)
    case = planted_cases[3]
    assert run.below_zero["W090"] == case["wrong"]["lowest_balance_cents"] == -3460
    # How many wallets go below zero depends on how the three partitions are read against each other.
    # It was 99 on these runs. The one wallet of the planted case is exact.
    assert case["wrong"]["wallets_seen_below_zero"] == 99 and len(run.below_zero) > 90
    assert run.partition_of["W090-0003"] != run.partition_of["W090-0004"]
    assert counts(run) == (0, 1)  # nothing is lost or doubled: only the order is wrong


def test_case_3_the_fix_with_the_wallet_as_the_key_the_order_holds(where):
    run = play(keyed=True, drill=plan.stop_one_reader(), where=where)
    assert run.partition_of["W090-0003"] == run.partition_of["W090-0004"]
    assert "W090" not in run.below_zero and set(run.below_zero) == {"W011"}  # only the resent payment


# ---- Case 1 stays fixed, and case 2 is bigger than it was


def test_case_1_stopping_all_three_readers_still_loses_nothing(where):
    run = play(drill=plan.stop_the_reader(), where=where)
    assert counts(run) == (0, 1) and run.starts == 6


def test_case_2_a_crash_now_reads_again_everything_since_the_last_commit(where):
    run = play(drill=plan.crash_the_reader(), where=where)
    assert (run.crashes, run.counted) == (3, 1624)
    assert counts(run) == (0, 63)  # 62 read again, and the resent payment. In milestone 1 it was 3
    assert (run.never_counted, run.counted_again) == (0, 62)


def test_case_2_committing_after_every_message_costs_one_per_crash_as_in_milestone_1(where):
    run = play(drill=plan.crash_the_reader(), commit_every=1, where=where)
    assert counts(run) == (0, 4)


# ---- Cases 5 and 6: seen here, fixed in milestone 3


def test_case_5_a_reader_that_joins_makes_the_group_count_twelve_again(where, planted_cases):
    run = play(drill=plan.a_reader_joins(), where=where)
    case = planted_cases[5]
    assert run.moved == case["wrong"]["partitions_moved"] == [2]
    assert counts(run) == (0, case["wrong"]["doubled"] + 1) == (0, 13) and run.counted_again == 12
    assert run.counted == 1562 + case["wrong"]["doubled"]


def test_case_6_one_broken_message_stops_its_partition_for_ever(where, planted_cases):
    run = play(drill=plan.a_broken_message(), where=where)
    case = planted_cases[6]
    assert run.gave_up_on == [case["wrong"]["partition_that_stops"]] == [0]
    assert run.crashes == case["wrong"]["restarts_before_giving_up"] + 1
    assert (run.never_counted, run.counted_again) == (case["wrong"]["lost"], case["wrong"]["doubled"]) == (254, 144)
    # The compare script sees only totals per wallet. A wallet that both loses and doubles hides some of each.
    said = case["wrong"]["the_compare_script_says"]
    assert counts(run) == (said["lost"], said["doubled"]) == (147, 38) and run.result["both_lost_and_doubled"]


def test_the_same_drill_twice_gives_the_same_numbers(where):
    first = play(drill=plan.crash_the_reader(), where=where)
    second = play(drill=plan.crash_the_reader(), where=where)
    assert counts(first) == counts(second) and first.partition_of == second.partition_of


def test_the_key_file_is_untouched_by_all_this():
    assert len(load_key()["wallet_balance"]) == 120
