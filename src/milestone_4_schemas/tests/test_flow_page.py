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


def test_the_page_opens_on_milestone_3_running_then_plays_the_releases_on_it(built):
    ids = [c["id"] for c in built["chapters"]]
    assert ids == ["was", "field", "rename", "cents", "schema", "proof", "price"]
    assert built["chapters"][0]["mode"] == "run"
    for chapter in built["chapters"][1:4]:
        assert chapter["tone"] == "fault" and chapter["issue"] and chapter["fix"] and chapter["scene"] == "m3"
        assert chapter["steps"][-1]["note"].startswith("we need:"), chapter["id"]


def test_milestone_3_s_numbers_come_from_milestone_3_s_own_code(built):
    before = flow_data.milestone_3()
    assert before["renamed"]["never_counted"] > 0 and before["cents"]["wrong_cells"] > 0
    assert (before["cents"]["lost"], before["cents"]["doubled"]) == (0, 0)  # every check green


def test_the_proof_refuses_the_rename_and_lets_no_wrong_amount_through(built):
    proof = next(c for c in built["chapters"] if c["id"] == "proof")["steps"]
    assert proof[0]["shows"]["value"] == "accepted" and proof[1]["shows"]["value"] == "refused"
    assert proof[2]["shows"]["value"] == "0" and proof[3]["shows"]["value"] == "0 and 0"


def test_what_changed_compares_milestone_3_with_milestone_4(built):
    for line in built["changed"]:
        assert line["problem"] and line["fix"] and line["verdict"]["word"]
