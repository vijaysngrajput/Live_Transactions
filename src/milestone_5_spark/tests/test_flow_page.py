"""The flow page and the recap hold exactly what the real runs produce, and say it in plain words."""

import pytest

from marigold_pipeline import flow_data


@pytest.fixture(scope="module")
def built():
    return flow_data.build()


def test_the_pages_hold_exactly_what_the_code_produces(built):
    assert flow_data.page_data() == built, "Run: uv run python -m marigold_pipeline.flow_data"
    recap = flow_data.build_recap(tests=flow_data.recap_page_data()["numbers"]["tests"])
    assert flow_data.recap_page_data() == recap, "Run: uv run python -m marigold_pipeline.flow_data"


def test_the_page_opens_on_milestone_4_running_then_breaks_it_three_ways(built):
    ids = [c["id"] for c in built["chapters"]]
    assert ids == ["was", "late", "calls", "memory", "spark", "proof", "late_cost", "price"]
    assert built["chapters"][0]["mode"] == "run" and built["chapters"][0]["scene"] == "m4"
    for chapter in built["chapters"][1:4]:
        assert (
            chapter["tone"] == "fault"
            and chapter["issue"]
            and chapter["fix"]
            and chapter["scene"] == "m4"
        )
        assert chapter["steps"][-1]["note"].startswith("we need:"), chapter["id"]


def test_the_spark_scene_draws_its_new_parts_and_counts_by_event_time(built):
    scene = built["scenes"]["m5"]
    assert {"spark", "state", "checkpoint"} <= set(scene["parts"]) and scene["event_time"]
    statuses = [e[8] for e in built["events"]]
    assert statuses.count(1) == 2  # the wrong clock, set aside
    assert statuses.count(2) == 2  # forty minutes late, dropped


def test_what_changed_compares_milestone_4_with_milestone_5(built):
    for line in built["changed"]:
        assert line["problem"] and line["fix"] and line["verdict"]["word"]
    first = built["changed"][0]
    assert first["before"] != "0" and first["after"] == "0"  # the wrong minute, fixed
