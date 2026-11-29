"""The whole stream, with the app's two releases. Planted cases 8 and 9: the fault and the fix.

The faults are played on milestone 3's way of reading, plain JSON with no schema: see
flow_data.py, which measures them on milestone 3's own code. Here the fault tests use the stream
alone, and the fix tests run this milestone's pipeline.
"""

import json

from drills import plan
from generator import planted
from generator import play as stream
from marigold_pipeline.pipeline import play


def counts(run) -> tuple[int, int]:
    return run.result["lost"], run.result["doubled"]


def test_a_quiet_day_in_avro_equals_the_answer_key_but_for_the_minutes(where):
    run = play(where=where)
    assert counts(run) == (0, 0) and run.result["wrong_minute"] == 5 and run.set_aside == 0


# ---- Case 8: the app adds a field


def test_case_8_the_fault_the_new_field_arrives_in_every_message_from_12_30():
    late = [m for m in stream.stream(("resend", "new_field")) if m.sent_time >= planted.NEW_FIELD_FROM]
    assert late and all(json.loads(m.text)["channel"] == "app" for m in late)


def test_case_8_the_fix_the_new_version_is_accepted_and_nothing_is_lost(where):
    run = play(where=where, releases=True)
    assert 2 not in run.refused and counts(run) == (0, 0) and run.set_aside == 0


def test_case_8_the_fix_readers_that_know_only_version_1_read_the_whole_day(where):
    run = play(where=where, releases=True, reader_version=1)
    assert counts(run) == (0, 0) and run.set_aside == 0


# ---- Case 9: the app renames `amount`, or sends cents in it


def test_case_9_the_fault_cents_in_amount_is_valid_json_with_a_number_100_times_too_big():
    late = [json.loads(m.text) for m in stream.stream(("resend", "cents")) if m.sent_time >= planted.IN_CENTS_FROM]
    assert late and all("." not in m["amount"] for m in late)


def test_case_9_the_fix_the_rename_is_refused_before_any_message_is_sent(where):
    run = play(where=where, releases=True)
    assert run.refused == [3] and counts(run) == (0, 0)


def test_case_9_the_fix_cents_are_set_aside_by_the_contract_then_fixed(where):
    run = play(where=where, releases=True, cents=True)
    assert run.set_aside == run.result["lost"] > 0
    assert list(run.reasons) == ["contract: amount must be dollars with two places, such as 18.40"]
    assert run.result["money_per_minute"]["right_count_wrong_amount"] == 0  # no wrong amount reached the dashboard


def test_case_9_the_fixed_cents_sent_again_are_counted_once(where):
    run = play(where=where, releases=True, cents=True, replay_fixed=True)
    assert run.replayed == run.set_aside and counts(run) == (0, 0)


# ---- Milestone 3's cases still hold in Avro


def test_three_crashes_still_count_nothing_twice(where):
    run = play(drill=plan.crash_the_reader(), where=where)
    assert counts(run) == (0, 0) and run.seen_again > 3


def test_a_cut_off_message_has_no_known_schema_and_is_put_back(where):
    run = play(drill=plan.a_broken_message(), where=where, replay_fixed=True)
    assert run.reasons == {"no known schema": 1} and counts(run) == (0, 0)
