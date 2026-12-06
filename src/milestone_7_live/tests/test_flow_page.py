"""The flow page and the recap hold exactly what the real runs and the scorecard produce."""

import pytest

from marigold_pipeline import flow_data


@pytest.fixture(scope="module")
def built(quiet):
    """The page, built from the quiet day that conftest played and showed once."""
    return flow_data.build()


def test_the_pages_hold_exactly_what_the_code_produces(built):
    assert flow_data.page_data() == built, "Run: uv run python -m marigold_pipeline.flow_data"
    recap = flow_data.build_recap(tests=flow_data.recap_page_data()["numbers"]["tests"])
    assert flow_data.recap_page_data() == recap, "Run: uv run python -m marigold_pipeline.flow_data"


def test_the_page_opens_on_milestone_6_running_then_breaks_it_four_ways(built):
    ids = [c["id"] for c in built["chapters"]]
    assert ids == ["was", "serve", "watch", "load", "bug", "live", "proof", "price"]
    assert built["chapters"][0]["mode"] == "run" and built["chapters"][0]["scene"] == "m6"
    for chapter in built["chapters"][1:5]:
        assert chapter["tone"] == "fault" and chapter["issue"] and chapter["fix"]
        assert chapter["steps"][-1]["note"].startswith("we need:"), chapter["id"]


def test_the_live_scene_draws_its_new_parts_and_the_spend_alert(built):
    scene = built["scenes"]["m7"]
    assert {"serving", "health", "batch"} <= set(scene["parts"])
    assert scene["alert"]["wallet"] == "W058"


def test_what_changed_compares_milestone_6_with_milestone_7(built):
    assert built["changed"]
    first = built["changed"][0]
    six, seven = flow_data.measured(6, "lost"), flow_data.measured(7, "lost")
    assert first["before"].startswith(f"lost {six['value']},") and first["after"].startswith(
        f"lost {seven['value']},"
    )
    assert first["verdict"] == flow_data._verdict(six["value"], seven["value"])
    for line in built["changed"]:
        assert line["problem"] and line["fix"] and line["before"] and line["after"]


def test_the_answer_to_the_payments_lead_is_built_from_the_scorecard(built):
    answer, m7 = built["answer"], (lambda n: flow_data.measured(7, n))
    assert answer["how_old"] == f"{m7('middle')['value']} s in the middle"
    assert answer["trust"].startswith(
        f"lost {m7('lost')['value']}, counted twice {m7('doubled')['value']}, wrong minute {m7('wrong_minute')['value']}: "
    )
    assert (
        answer["trust"].endswith("equal to the answer key, in Postgres and in ClickHouse")
        == flow_data.both_equal()
    )


def _tests_written() -> int:
    """The tests of this milestone, counted in their files: no pytest run, no container."""
    import ast

    return sum(
        isinstance(node, ast.FunctionDef) and node.name.startswith("test_")
        for path in (flow_data.MILESTONE_DIR / "tests").glob("test_*.py")
        for node in ast.parse(path.read_text()).body
    )


@pytest.mark.needs_nothing
def test_the_recap_and_the_readme_count_the_tests_there_are():
    numbers = flow_data.recap_page_data()["numbers"]
    assert numbers["tests"] == _tests_written()
    row = (flow_data.MILESTONE_DIR / "README.md").read_text().split("| Notebooks | Tests |")[1]
    cells = [c.strip() for c in row.splitlines()[2].strip("|").split("|")]
    containers = flow_data.measured(7, "containers")["value"]
    wanted = [numbers[k] for k in ("notebooks", "tests", "drills", "planted_cases_fixed", "words")]
    assert cells == [str(n) for n in wanted + [containers]]


@pytest.mark.needs_nothing
def test_the_readme_the_pages_and_the_scorecard_say_the_same_thing_is_still_wrong():
    import json

    said = flow_data.STILL_WRONG
    card = json.loads(flow_data.SCORECARD.read_text())
    assert [m["still_wrong"] for m in card["milestones"] if m["milestone"] == 7] == [said]
    assert flow_data.recap_page_data()["still_wrong"] == said
    assert f'"still_wrong": {json.dumps(said)}' in flow_data.PAGE.read_text(encoding="utf-8")
    assert f"> {said}\n" in (flow_data.MILESTONE_DIR / "README.md").read_text()
