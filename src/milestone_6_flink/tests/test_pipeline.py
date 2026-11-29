"""The whole stream through the Flink job, held against the answer key and the planted cases."""

import pytest

from compare import tables
from generator import planted
from generator import play as stream
from marigold_pipeline.config import STORE
from marigold_pipeline.pipeline import play

from .conftest import new_space, remove


def _played(**how):
    where = new_space()
    try:
        run = play(where, **how)
        made = tables.read_postgres(STORE, where.schema)
    finally:
        remove(where)
    return run, made


@pytest.fixture(scope="module")
def quiet():
    return _played()


def test_a_quiet_day_equals_the_answer_key(quiet):
    run, _ = quiet
    assert (run.result["lost"], run.result["doubled"], run.result["wrong_minute"]) == (0, 0, 0)
    assert run.result["equal"] and run.restarts == 0


def test_case_11_the_payments_forty_minutes_late_are_kept_and_recorded_as_late(
    quiet, planted_cases
):
    run, made = quiet
    late = {e["transaction_id"] for e in planted_cases[11]["events"]}
    assert late <= {row["transaction_id"] for row in run.late}
    for event in planted_cases[11]["events"]:
        assert (event["happened_at"][:16], event["merchant_category"]) in made["money_per_minute"]


def test_case_13_the_wrong_clock_is_counted_at_the_time_it_was_sent(quiet, planted_cases):
    run, made = quiet
    assert {row["transaction_id"] for row in run.corrected} == {
        e["transaction_id"] for e in planted_cases[13]["events"]
    }
    assert made["wallet_balance"]["W102"]["transactions"] == 2
    right = planted_cases[13]["right"]["minute_of_the_payment"]
    assert (right, "cafe") in made["money_per_minute"]  # counted at 12:26, the time it was sent
    assert not any(minute.startswith("2026-11-27T14") for minute, _ in made["money_per_minute"])


def test_with_no_clock_rule_one_partition_s_watermark_jumps_and_nothing_is_lost(planted_cases):
    run, _ = _played(trust_clock=True)
    assert run.result["lost"] == 0 and run.result["doubled"] == 0
    assert run.result["wrong_minute"] == 1  # W102's payment, in its phone's 14:26
    # the jump stayed in W102's partition: had the job's watermark jumped two hours, every payment
    # after 12:10 would be late. Only the forty-minutes-late payments of case 11 are.
    assert {r["transaction_id"] for r in run.late} == {
        e["transaction_id"] for e in planted_cases[11]["events"]
    }


def test_a_savepoint_stop_and_a_new_job_from_it_changes_nothing():
    run, _ = _played(drill="stop-with-a-savepoint")
    assert run.savepoint.startswith("s3://")
    assert run.savepoint.rstrip("/") in (
        run.checkpoints["restored_from"] or ""
    )  # the new job started from it
    assert (run.result["lost"], run.result["doubled"]) == (0, 0)


def test_case_12_a_quiet_partition_is_idle_minutes_close_meanwhile_and_nothing_is_lost(quiet):
    run, _ = _played(drill="a-quiet-partition")
    quiet_ids = {m.transaction_id for m in run.held}
    for message in stream.stream(("resend",)):  # nothing reached partition 0 while it was quiet
        if planted.QUIET_FROM <= message.sent_time < planted.QUIET_UNTIL:
            assert (
                message.transaction_id in quiet_ids
                or run.partition_of[message.transaction_id] != planted.QUIET_PARTITION
            ), message.transaction_id
    assert run.result["lost"] == 0 and run.result["doubled"] == 0
    assert run.closed_while_quiet > 0  # the other partitions moved the watermark on
    assert len(run.late) > len(
        quiet[0].late
    )  # its messages came late when it woke: kept, and counted


def test_case_12_with_no_idleness_no_minute_closes_while_the_partition_is_quiet():
    run, _ = _played(drill="a-quiet-partition", idle=False)
    assert run.result["lost"] == 0 and run.closed_while_quiet == 0


def test_a_killed_taskmanager_is_restarted_from_its_checkpoint_and_nothing_is_counted_twice():
    run, _ = _played(drill="kill-the-taskmanager")
    assert run.restarts >= 1
    assert run.checkpoints["restored"] >= 1  # restored from a checkpoint, not started from nothing
    assert "/flink/" in (run.checkpoints["restored_from"] or "")
    assert (run.result["lost"], run.result["doubled"]) == (0, 0)


def test_a_broken_message_is_set_aside_and_the_job_goes_on():
    run, _ = _played(drill="a-broken-message")
    assert run.set_aside == 1
    # the cut-off message was a real payment: set aside, so it is the one transaction not counted
    assert (run.result["lost"], run.result["doubled"]) == (1, 0)


def test_a_payment_before_its_top_up_takes_the_wallet_below_zero_without_the_hold(planted_cases):
    run, _ = _played(drill="a-payment-before-its-top-up", hold=False)
    assert run.below_zero == {"W090": planted_cases[3]["wrong"]["lowest_balance_cents"]}
    assert run.result["lost"] == 0


def test_a_payment_before_its_top_up_waits_for_it_and_no_wallet_goes_below_zero():
    run, _ = _played(drill="a-payment-before-its-top-up")
    assert run.below_zero == {} and run.result["lost"] == 0
