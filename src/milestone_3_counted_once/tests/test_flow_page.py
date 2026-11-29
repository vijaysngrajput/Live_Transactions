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


def test_the_page_opens_on_milestone_2_running_then_breaks_it_four_ways(built):
    ids = [c["id"] for c in built["chapters"]]
    assert ids == ["was", "restart", "twice", "store", "broken", "once", "proof", "price"]
    first = built["chapters"][0]
    assert first["mode"] == "run" and first["tone"] == "story"
    for chapter in built["chapters"][1:5]:
        assert chapter["tone"] == "fault" and chapter["issue"] and chapter["fix"]
        assert chapter["steps"][-1]["note"].startswith("we need:"), chapter["id"]


def test_every_close_up_step_has_a_caption_and_three_partitions(built):
    for chapter in built["chapters"]:
        for step in chapter.get("steps", []):
            assert step["caption"] and len(step["tapes"]) == 3 and len(step["readers"]) == 3


def test_the_proof_is_counted_twice_zero(built):
    proof = next(c for c in built["chapters"] if c["id"] == "proof")["steps"]
    assert proof[0]["shows"]["value"] == "0" and proof[1]["shows"]["value"] == "0"
    assert proof[3]["shows"]["value"] == "0"


def test_what_changed_compares_milestone_2_with_milestone_3(built):
    lines = {line["ask"]: line for line in built["changed"]}
    crash = lines["A reader crashes 3 times. How many are counted twice?"]
    assert crash["after"] == "0" and crash["verdict"]["tone"] == "good"
    for line in built["changed"]:
        assert line["problem"] and line["fix"] and line["verdict"]["word"]


def test_the_recap_tells_the_three_guarantees_apart(built):
    recap = flow_data.recap_page_data()
    most, least, once = recap["guarantees"]
    assert most["lost"] > 0 and least["doubled"] > 0 and (once["lost"], once["doubled"]) == (0, 0)
    assert recap["seen_again"] > 0 and recap["speed"]["once"] > 0
