"""The flow page and the recap page must never show a number that the code did not produce."""

import re

from generator import cases
from marigold_pipeline import flow_data


def test_the_flow_page_holds_exactly_what_the_code_produces_now():
    assert flow_data.page_data() == flow_data.build(), (
        "milestone_1_flow.html is out of date. Run: uv run python -m marigold_pipeline.flow_data"
    )


def test_the_recap_page_holds_exactly_what_the_code_produces_now():
    page = flow_data.recap_page_data()
    assert page == flow_data.build_recap(tests=page["numbers"]["tests"]), (
        "milestone_1_recap.html is out of date. Run: uv run python -m marigold_pipeline.flow_data"
    )


def test_the_five_boxes_are_drawn_in_the_fixed_order_with_four_strips_not_built_yet():
    data = flow_data.page_data()
    assert [b["name"] for b in data["boxes"]] == ["Phones", "Transport", "Processor", "Store", "Dashboard"]
    assert data["strips"] == ["Dead-letter queue", "Schema registry", "State and checkpoints", "Monitoring"]
    assert set(data["before"]) == set(data["after"]) == {b["id"] for b in data["boxes"]}


def test_the_pipeline_is_drawn_twice_and_only_two_boxes_changed():
    data = flow_data.page_data()
    changed = [box for box in data["before"] if data["before"][box] != data["after"][box]]
    assert changed == ["transport", "processor"]
    assert data["before"]["transport"] == "nothing" and data["after"]["transport"] == "a file: events.log"


def test_the_reader_can_follow_four_planted_cases():
    data = flow_data.page_data()
    assert [c["id"] for c in data["cases"]] == ["stop", "crash_after", "crash_before", "offline"]
    for case in data["cases"]:
        assert case["dashboard_says"] != case["answer_key_says"]
        assert sum(bool(s["plant"]) for s in case["steps"]) >= 1  # "play the fault again"
        assert case["steps"][-1]["counts"]  # ends on what the compare script counts
        for step in case["steps"]:
            assert step["title"] and step["text"] and step["clock"]
            assert step["word"]["meaning"] == flow_data.WORDS[step["word"]["term"]]
            assert step["active"] in step["boxes"] or step["active"] in ("phones", "processor")
            assert step["phase"] in ("before", "after")


def test_case_1_shows_the_fault_and_then_the_fix_with_the_real_four_events():
    case = flow_data.page_data()["cases"][0]
    phases = [s["phase"] for s in case["steps"]]
    assert phases == sorted(phases, key=["before", "after"].index)  # first wrong, then right
    lost = next(s for s in case["steps"] if s["id"] == "lost")
    real = [t.transaction_id for t in cases.sent_while_the_reader_is_down()]
    assert [c["id"] for c in lost["boxes"]["transport"]["cards"]] == real
    assert all(c["tone"] == "bad" for c in lost["boxes"]["transport"]["cards"])
    wrong = next(s for s in case["steps"] if s["id"] == "wrong_number")
    right = next(s for s in case["steps"] if s["id"] == "right_number")
    assert (wrong["counts"]["lost"], right["counts"]["lost"]) == (4, 0)
    assert (case["dashboard_says"], case["answer_key_says"]) == ("1 payment, $2.86", "3 payments, $11.01")
    assert "-$49.91" in wrong["text"]


def test_case_2_shows_both_orders_of_the_two_lines():
    after, before = flow_data.page_data()["cases"][1:3]
    assert (after["dashboard_says"], before["dashboard_says"]) == ("-$4.96", "$34.60")
    assert after["answer_key_says"] == before["answer_key_says"] == "$14.82"
    assert after["steps"][-1]["counts"] == {"lost": 0, "doubled": 3, "wrong_minute": 5}
    assert before["steps"][-1]["counts"] == {"lost": 3, "doubled": 0, "wrong_minute": 5}
    assert "169,900" in after["steps"][1]["text"] and "170,127" in after["steps"][1]["text"]
    assert any("counts the transaction twice" in (s.get("code") or "") for s in after["steps"])
    assert any("loses the transaction" in (s.get("code") or "") for s in before["steps"])


def test_every_word_of_the_milestone_is_on_the_page_and_taught_at_a_step():
    data = flow_data.page_data()
    words = {w["term"]: w["meaning"] for w in data["words"]}
    assert len(words) == 11 and words == flow_data.WORDS
    taught = {step["word"]["term"] for step in data["cases"][0]["steps"]}
    assert taught == set(words)


def test_the_page_ends_with_the_scorecard_row_and_what_is_still_wrong():
    data, recap = flow_data.page_data(), flow_data.recap_page_data()
    wrong = (
        "One file on one disk, one reader. A second team cannot read it. "
        "It cannot be made faster. If the disk dies, the events die."
    )
    assert data["still_wrong"] == recap["still_wrong"] == wrong
    assert {r["factor"] for r in data["scorecard"]} == {"correct", "fresh", "fast", "survives", "cost", "effort"}
    assert data["scorecard"] == recap["scorecard"]


def test_the_recap_counts_are_real(request):
    recap = flow_data.recap_page_data()
    numbers = recap["numbers"]
    assert numbers["notebooks"] == len(list((flow_data.MILESTONE_DIR / "notebooks").glob("0*.ipynb"))) == 8
    assert numbers["words"] == 11 and numbers["drills"] == 4
    assert (numbers["lost_before"], numbers["lost_after"], numbers["wrong_minute"]) == (4, 0, 5)
    assert [(r["lost"], r["doubled"]) for r in recap["runs"]] == [(0, 0), (4, 0), (0, 0), (0, 751), (0, 3), (3, 0)]
    assert len(recap["quiz"]) == 3 and all(q["question"] and q["answer"] for q in recap["quiz"])
    assert len(recap["learned"]) == 5
    if not request.config.args or request.config.args == ["tests"]:  # the whole suite is running
        assert numbers["tests"] == request.session.testscollected


def test_each_page_is_one_self_contained_file():
    for page in (flow_data.PAGE, flow_data.RECAP_PAGE):
        html = page.read_text(encoding="utf-8")
        assert not re.search(r'(src|href)="https?://(?!docs\.astral\.sh)', html), page.name
        assert "<script src" not in html and "<link " not in html, page.name
        assert html.count('<script type="application/json" id="page-data">') == 1, page.name
