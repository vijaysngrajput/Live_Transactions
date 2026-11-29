"""The whole stream through the Spark job, held against the answer key and the planted cases.

Each run plays the 1,562 messages five minutes at a time, so it takes about a minute.
"""

import pytest

from compare import tables
from marigold_pipeline.config import STORE
from marigold_pipeline.pipeline import play
from marigold_pipeline.schemas import CLOCK_RULE

from .conftest import new_space, remove


def _played(**how):
    where = new_space()
    run = play(where, **how)
    made = tables.read_postgres(STORE, where.schema)
    remove(where)
    return run, made


@pytest.fixture(scope="module")
def quiet():
    return _played()


@pytest.fixture(scope="module")
def naive():
    return _played(guard_clock=False)


def test_a_quiet_day_counts_every_payment_in_its_own_minute_and_none_twice(quiet):
    run, _ = quiet
    assert run.result["wrong_minute"] == 0 and run.result["doubled"] == 0
    assert run.sent == 1562 and run.restarts == 0


def test_case_10_the_phone_four_minutes_offline_is_in_its_own_minutes(quiet, planted_cases):
    _, made = quiet
    for event in planted_cases[10]["events"]:
        minute = event["happened_at"][:16]
        assert (minute, event["merchant_category"]) in made["money_per_minute"], minute


def test_case_11_forty_minutes_late_is_past_the_watermark_and_dropped(quiet, planted_cases):
    _, made = quiet
    late = planted_cases[11]["events"]
    w077 = made["wallet_balance"]["W077"]
    assert w077["transactions"] == 3 - len(
        late
    )  # the wallet has 3 transactions: its two late payments are missing


def test_case_13_the_wrong_clock_is_set_aside_by_the_clock_rule(quiet):
    run, made = quiet
    assert run.set_aside == {"contract: " + CLOCK_RULE: 2}
    assert "W102" not in made["wallet_balance"]


def test_every_lost_transaction_is_explained(quiet):
    run, _ = quiet
    assert run.result["lost"] == 2 + 2  # case 11, past the watermark; case 13, set aside


def test_without_the_clock_rule_one_wrong_clock_moves_the_watermark_two_hours(naive):
    run, _ = naive
    after_twelve_ten = dict(run.watermarks)["12:10"]
    assert after_twelve_ten >= "2026-11-27T14:00"  # the phone's 14:10, less five minutes
    assert run.result["lost"] > 500  # every honest event after it is late
    assert run.set_aside == {}


def test_stopping_the_job_and_starting_it_from_its_checkpoint_changes_nothing(quiet):
    run, _ = _played(drill="stop-the-job")
    assert run.restarts == 1
    assert (run.result["lost"], run.result["doubled"], run.result["wrong_minute"]) == (
        quiet[0].result["lost"],
        0,
        0,
    )


def test_a_write_that_crashes_half_way_is_written_again_and_counts_nothing_twice(quiet):
    run, _ = _played(drill="crash-a-write")
    assert run.restarts == 1
    assert (run.result["lost"], run.result["doubled"]) == (quiet[0].result["lost"], 0)


def test_a_message_with_no_schema_is_set_aside_with_its_reason():
    run, _ = _played(drill="a-broken-message")
    assert run.set_aside.get("no known schema") == 1


def test_case_12_a_quiet_partition_does_not_stop_the_watermark_it_loses_its_late_messages(quiet):
    run, _ = _played(drill="a-quiet-partition")
    marks = dict(run.watermarks)
    assert marks["12:45"] >= "2026-11-27T12:44"  # the other two partitions moved it on
    dropped = run.result["lost"] - quiet[0].result["lost"]
    assert 0 < dropped < len(run.held)  # the held messages older than the watermark, and only those
