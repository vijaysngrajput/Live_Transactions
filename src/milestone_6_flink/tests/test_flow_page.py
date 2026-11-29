"""The flow page and the recap hold exactly what the real runs and the scorecard produce."""

import pytest

from marigold_pipeline import flow_data


@pytest.fixture(scope="module")
def built():
    return flow_data.build()


def test_the_pages_hold_exactly_what_the_code_produces(built):
    assert flow_data.page_data() == built, "Run: uv run python -m marigold_pipeline.flow_data"
    recap = flow_data.build_recap(tests=flow_data.recap_page_data()["numbers"]["tests"])
    assert flow_data.recap_page_data() == recap, "Run: uv run python -m marigold_pipeline.flow_data"


def test_the_page_opens_on_milestone_5_running_then_breaks_it_four_ways(built):
    ids = [c["id"] for c in built["chapters"]]
    assert ids == [
        "was",
        "late",
        "partition",
        "clock",
        "batch",
        "flink",
        "proof",
        "order",
        "survive",
        "price",
    ]
    assert built["chapters"][0]["mode"] == "run" and built["chapters"][0]["scene"] == "m5"
    for chapter in built["chapters"][1:5]:
        assert (
            chapter["tone"] == "fault"
            and chapter["issue"]
            and chapter["fix"]
            and chapter["scene"] == "m5"
        )
        assert chapter["steps"][-1]["note"].startswith("we need:"), chapter["id"]


def test_the_flink_scene_draws_its_new_parts_and_keeps_late_events(built):
    scene = built["scenes"]["m6"]
    assert {"flink", "state", "checkpoint", "side"} <= set(scene["parts"]) and scene["keeps_late"]
    flink = [e[9] for e in built["events"]]
    spark = [e[8] for e in built["events"]]
    assert (
        flink.count(4) == spark.count(2) == 2
    )  # the two late payments: dropped by Spark, kept by Flink
    assert (
        flink.count(5) == spark.count(1) == 2
    )  # the wrong clock: set aside by Spark, corrected by Flink
    assert flow_data.quiet().set_aside == 0  # on a quiet day the Flink job sets nothing aside


def test_what_changed_compares_milestone_5_with_milestone_6(built):
    assert built["changed"]
    lost = built["changed"][0]
    before, after = flow_data.measured(5, "lost")["value"], flow_data.measured(6, "lost")["value"]
    assert (lost["before"], lost["after"]) == (str(before), str(after))
    assert lost["verdict"] == flow_data._verdict(before, after)
    for line in built["changed"]:
        assert line["problem"] and line["fix"] and line["before"] and line["after"]
