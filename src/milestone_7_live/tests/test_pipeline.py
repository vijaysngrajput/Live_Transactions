"""The whole stream through the live job: the spend alert, the serving store, and four drills of a live day."""

import pytest

from marigold_pipeline.alerts import against_key
from marigold_pipeline.config import BEHIND_ALERT_SECONDS
from marigold_pipeline.measure import watched
from marigold_pipeline.pipeline import play

from .conftest import new_space, remove


def _played(**how):
    where = new_space()
    try:
        return play(where, **how)
    finally:
        remove(where)


def _watched(drill: str) -> dict:
    """The drill, with Grafana's two alerts watched while it runs."""
    where = new_space()
    try:
        return watched(drill, where.name)
    finally:
        remove(where)


def _most_behind(run) -> float:
    return max(s[3] for s in run.samples if s[3] is not None)


def _busiest_share(run) -> float:
    return max(run.busiest.values()) / sum(run.busiest.values())


def test_a_quiet_day_equals_the_answer_key_in_both_stores(quiet):
    assert quiet.result["equal"] and quiet.served["equal"]


def test_the_spend_alert_is_raised_for_w058_only_as_the_answer_key_says(quiet):
    found = against_key(quiet.alerts)
    assert found["equal"], found["text"]


@pytest.mark.drill
def test_sale_day_loses_nothing_each_hot_key_takes_its_minute_and_its_alerts_are_kept_apart(quiet):
    sale = _watched("sale-day")
    run = sale["run"]
    assert (run.result["lost"], run.result["doubled"]) == (0, 0)
    assert (run.served["lost"], run.served["doubled"]) == (0, 0)
    # the sale's minutes of one category are a few keys: each takes nearly all its minute, on one copy
    assert run.hot_work and all(w["key"] > 0.9 * w["minute_payments"] for w in run.hot_work)
    # over the whole day the busiest copy's share still rises, a little
    assert _busiest_share(run) > _busiest_share(quiet)
    # the sale's made-up wallets overspend, and their alerts are kept out of the stream's own
    assert run.sale_alerts
    assert not [a for a in run.alerts if a["wallet_id"].startswith("L")]
    assert against_key(run.alerts)["equal"]
    assert not against_key(run.alerts + run.sale_alerts)["equal"]
    # the behind alert says what the samples say: past its line, it fires and clears; under it, quiet
    if _most_behind(run) > BEHIND_ALERT_SECONDS:
        assert sale["alert_fired"] and sale["cleared"]
    else:
        assert not sale["alert_fired"]


@pytest.mark.drill
def test_adding_partitions_while_it_runs_moves_wallets_and_loses_nothing():
    run = _played(drill="add-partitions")
    assert run.moved and run.result["lost"] == 0 and run.result["doubled"] == 0


@pytest.mark.drill
def test_the_refund_bug_is_repaired_by_replaying_the_log():
    run = _played(drill="a-bug-that-doubles-refunds")
    assert not run.result["equal"]  # the bug: refunds given back twice
    assert run.repair["result"]["equal"] and run.repair["served"]["equal"]
    # the nightly batch total, with its own code, sees every wrong wallet, then none
    assert run.repair["batch_differs"] == (run.result["wallet_balance"]["differ"], 0)
    assert run.repair["empty_before"] == (
        0,
        0,
    )  # the wait was for the replay, not the old run's rows


@pytest.mark.drill
def test_the_job_stopped_twenty_seconds_falls_behind_past_the_alert_and_catches_up():
    behind = _watched("the-job-falls-behind")
    run = behind["run"]
    samples = [s[3] for s in run.samples if s[3] is not None]
    assert max(samples) > BEHIND_ALERT_SECONDS  # more than the alert's rule
    assert samples[-1] < BEHIND_ALERT_SECONDS  # and it caught up
    # Grafana's two alerts: behind fires, then clears while the monitor still writes; stale fires too
    assert behind["alert_fired"] and behind["cleared"]
    assert behind["stale_fired_at_seconds"]
    assert (run.result["lost"], run.result["doubled"], run.served["lost"]) == (0, 0, 0)


@pytest.mark.drill
def test_a_killed_taskmanager_loses_and_doubles_nothing_in_either_store():
    run = _played(drill="kill-the-taskmanager")
    assert run.restarts >= 1
    assert (run.result["lost"], run.result["doubled"]) == (0, 0)
    assert (run.served["lost"], run.served["doubled"]) == (0, 0)
