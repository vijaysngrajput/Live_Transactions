"""The whole stream through Kafka, with each planted case this milestone fixes.

Every planted case has two tests: the fault, run with milestone 2's reader ("at-least-once"),
and the fix, run with this milestone's reader. Cases 2, 4, 5, 6 and 7 are fixed here. Case 7,
the store that is down, runs on real time: see test_drills.py.
"""

from drills import plan
from generator import play as stream
from marigold_pipeline.pipeline import play


def counts(run) -> tuple[int, int]:
    return run.result["lost"], run.result["doubled"]


def test_a_quiet_day_equals_the_answer_key_but_for_the_minutes(where):
    run = play(where=where)
    assert counts(run) == (0, 0) and run.result["wrong_minute"] == 5
    assert (run.sent, run.counted, run.seen_again) == (1562, 1561, 1)  # the payment the app sends twice
    assert run.below_zero == {}


# ---- Case 2: the reader crashes between counting and saving its place


def test_case_2_the_fault_counted_twice_with_milestone_2_s_reader(where):
    run = play(drill=plan.crash_the_reader(), where=where, guarantee="at-least-once")
    assert run.crashes == 3 and run.result["lost"] == 0
    assert run.counted_again == run.result["doubled"] > 3  # every message since the last commit, three times, and the resent payment


def test_case_2_the_fault_lost_when_the_place_is_saved_first(where):
    run = play(drill=plan.crash_the_reader(), where=where, guarantee="at-most-once")
    assert run.never_counted == run.result["lost"] == 3


def test_case_2_the_fix_three_crashes_count_nothing_twice(where):
    run = play(drill=plan.crash_the_reader(), where=where)
    assert run.crashes == 3 and counts(run) == (0, 0) and run.counted_again == 0
    assert run.seen_again > 3  # the messages were delivered again; they were not counted again


# ---- Case 4: the app sends one payment twice


def test_case_4_the_fault_counted_twice_with_milestone_2_s_reader(where, planted_cases):
    run = play(where=where, guarantee="at-least-once")
    assert run.result["doubled"] == planted_cases[4]["wrong"]["doubled"] == 1


def test_case_4_the_fix_the_same_id_is_counted_once(where):
    run = play(where=where)
    assert run.result["doubled"] == 0 and run.seen_again == 1
    assert stream.resent().wallet_id not in run.below_zero


# ---- Case 5: a reader joins the group while work is in hand


def test_case_5_the_fault_work_in_hand_is_counted_again(where):
    run = play(drill=plan.a_reader_joins(), where=where, guarantee="at-least-once")
    assert run.moved and run.counted_again > 1


def test_case_5_the_fix_a_rebalance_counts_nothing_twice(where):
    run = play(drill=plan.a_reader_joins(), where=where)
    assert run.moved and counts(run) == (0, 0) and run.seen_again > 1


# ---- Case 6: one message is not valid


def test_case_6_the_fault_the_message_cannot_be_read(where, planted_cases):
    run = play(drill=plan.a_broken_message(), where=where)
    assert run.set_aside == 1 and run.never_counted == 1  # set aside: nothing behind it is stuck
    assert planted_cases[6]["wrong"]  # milestone 2 left a third of the dashboard frozen


def test_case_6_the_fix_set_aside_then_put_back_counts_everything_once(where):
    run = play(drill=plan.a_broken_message(), where=where, replay_fixed=True)
    assert run.set_aside == 1 and run.replayed == 1
    assert counts(run) == (0, 0) and run.never_counted == 0 and run.counted_again == 0
