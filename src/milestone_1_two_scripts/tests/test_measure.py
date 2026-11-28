"""The measurements for the scorecard run on the two real programs."""

import json

from generator import play as stream
from generator.planted import at
from marigold_pipeline import flow_data, measure


def test_freshness_is_the_time_from_the_event_to_the_counted_row():
    found = measure.freshness(start=at(12, 18), end=at(12, 19), speed=30.0)
    sent = len(stream.in_order(at(12, 18), at(12, 19)))
    assert found["transactions"] == sent  # every event of that minute was counted
    assert 0 < found["middle_seconds"] < 30
    assert found["slowest_seconds"] > 200  # the phone that was offline: paid 12:14:40, sent 12:18:21


def test_the_reader_keeps_up_with_a_slow_sender():
    found = measure.load(rates=(200,), seconds=1.0)
    assert found["holds_per_second"] == 200 and found["steps"][0]["lines_behind"] <= 50


def test_the_effort_is_counted_from_the_files():
    found = measure.effort()
    assert found["moving_parts"] == 4 and found["on_call_checks"] == 3
    assert 150 < found["lines_of_our_own_code"] < 260


def test_the_scorecard_says_what_the_code_counts_now():
    rows = {(r["factor"], r["name"]): r for r in flow_data.scorecard_rows()}
    assert rows, "Run: uv run python -m scorecard measure --milestone 1"
    assert rows[("effort", "lines")]["value"] == measure.effort()["lines_of_our_own_code"]
    assert [rows[("correct", n)]["value"] for n in ("lost", "doubled", "wrong_minute")] == [0, 0, 5]
    assert rows[("survives", "stop_reader")]["value"] == "lost 0, counted twice 0"
    assert rows[("survives", "crash_reader")]["value"] == "counted twice 3"
    assert rows[("cost", "cloud")]["kind"] == "estimate"
    card = json.loads(flow_data.SCORECARD.read_text())
    for row in card["rows"]:
        assert row["kind"] in ("measured", "estimate", "not_applicable")
        if row["kind"] == "estimate":
            assert row["link"].startswith("https://") and row["date"]
        if row["kind"] == "measured":
            assert row["command"].startswith("uv run ")
