"""The flow page and the recap page must never show a number that the code did not produce."""

import re

from generator import cases
from generator.generate import messages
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


def test_the_five_boxes_are_named_in_the_fixed_order_with_four_strips_not_built_yet():
    data = flow_data.page_data()
    assert [b["name"] for b in data["boxes"]] == ["Phones", "Transport", "Processor", "Store", "Dashboard"]
    assert data["strips"] == ["Dead-letter queue", "Schema registry", "State and checkpoints", "Monitoring"]
    html = flow_data.PAGE.read_text(encoding="utf-8")
    places = [html.index(f'aria-label="{b["name"]}"') for b in data["boxes"]]
    assert places == sorted(places)  # drawn left to right in that order


def test_the_page_plays_the_real_stream_message_by_message():
    data = flow_data.page_data()
    real = list(messages())
    assert len(data["events"]) == len(real) == 1561
    for row, t in zip(data["events"], real, strict=True):
        assert row[:3] == [t.transaction_id, t.kind[0], t.amount_cents]
        assert data["categories"][row[3]] == t.merchant_category
        assert row[5] == flow_data.ms(t.sent_time) and row[6] == flow_data.ms(t.happened_at)
    assert [row[5] for row in data["events"]] == sorted(row[5] for row in data["events"])


def test_the_story_is_the_business_then_the_pipeline_then_the_faults():
    chapters = flow_data.page_data()["chapters"]
    assert [c["id"] for c in chapters] == ["business", "running", "stop", "file", "crash_after", "crash_before"]
    assert [c["tone"] for c in chapters] == ["story", "story", "fault", "fix", "fault", "fault"]
    assert chapters[0]["loop"] and chapters[1]["loop"]  # the pipeline runs without end before anything breaks
    for chapter in chapters:
        assert chapter["title"] and chapter["text"] and chapter["from"] < chapter["to"]
        assert chapter["scenario"] in flow_data.page_data()["scenarios"]


def played(data: dict, name: str) -> dict:
    """Do in Python what the page does in the browser: add up the stream, as this run counted it."""
    counted = data["scenarios"][name]["counted"]
    lost = doubled = total = 0
    wallets: dict[str, int] = {}
    cells: dict[tuple[int, int], list[int]] = {}
    for transaction_id, kind, cents, category, _, sent, _ in data["events"]:
        times = counted.get(transaction_id, 1)
        lost += times == 0
        doubled += times == 2
        total += times
        wallets[transaction_id[:4]] = wallets.get(transaction_id[:4], 0) + times * (-cents if kind == "p" else cents)
        if kind == "p" and times:
            cell = cells.setdefault((sent // 60000, category), [0, 0])
            cell[0] += times
            cell[1] += times * cents
    return {"lost": lost, "doubled": doubled, "total": total, "wallets": wallets, "cells": cells}


def test_what_the_page_adds_up_is_what_the_real_run_wrote_to_the_store():
    data, facts = flow_data.page_data(), flow_data.facts()
    for name in data["scenarios"]:
        page, real = played(data, name), facts[name]
        assert (page["lost"], page["doubled"]) == (real["run"].result["lost"], real["run"].result["doubled"]), name
        assert page["total"] == real["run"].counted, name
        assert data["scenarios"][name]["result"]["wrong_minute"] == 5
        for wallet, row in real["final"]["wallet_balance"].items():
            assert page["wallets"][wallet] == row["balance_cents"], (name, wallet)
        for (minute, category), row in real["final"]["money_per_minute"].items():
            hour, minutes = int(minute[11:13]), int(minute[14:16])
            cell = page["cells"][((hour - 11) * 60 + minutes - 30, data["categories"].index(category))]
            assert cell == [row["payments"], row["amount_cents"]], (name, minute, category)


def test_the_first_fault_and_its_fix_play_the_same_ten_seconds():
    data = flow_data.page_data()
    stop, fixed = data["scenarios"]["stop_direct"], data["scenarios"]["stop_file"]
    real = [t.transaction_id for t in cases.sent_while_the_reader_is_down()]
    assert stop["down"] == fixed["down"] and stop["down"][1] - stop["down"][0] == 10_000
    assert stop["counted"] == dict.fromkeys(real, 0) and fixed["counted"] == {}
    assert (stop["keeps"], fixed["keeps"]) == (False, True)
    assert (stop["transport"], fixed["transport"]) == ("nothing", "a file: events.log")
    fault, fix = data["chapters"][2], data["chapters"][3]
    assert (fault["from"], fault["to"]) == (fix["from"], fix["to"])
    assert fault["from"] < stop["down"][0] and stop["down"][1] < fault["to"]
    assert "-$49.91" in " ".join(fault["points"]) and "1 payment, $2.86" in " ".join(fault["points"])
    assert "$0.09" in " ".join(fix["points"])


def test_the_second_fault_is_shown_in_both_orders_of_the_two_lines():
    data = flow_data.page_data()
    after, before = data["scenarios"]["crash_after"], data["scenarios"]["crash_before"]
    crash = [t.transaction_id for t in cases.crash_transactions()]
    assert after["crash_on"] == before["crash_on"] == crash
    assert after["counted"] == dict.fromkeys(crash, 2) and before["counted"] == dict.fromkeys(crash, 0)
    first, second = data["chapters"][4], data["chapters"][5]
    assert "counts the transaction twice" in first["code"] and "loses the transaction" in second["code"]
    assert "-$4.96" in " ".join(first["points"]) and "$34.60" in " ".join(second["points"])
    assert first["watch"] == second["watch"] == "W106"


def test_each_crash_is_shown_close_up_in_five_steps_that_end_on_what_the_real_run_did():
    data = flow_data.page_data()
    first, second = data["chapters"][4]["closeup"], data["chapters"][5]["closeup"]
    for closeup, scenario in ((first, "crash_after"), (second, "crash_before")):
        assert closeup["id"] == "W106-0007" and closeup["line"] == 761
        assert closeup["label"] == "line 761: Wallet W106 pays $19.78"
        assert len(closeup["steps"]) == 5 and all(step["caption"] for step in closeup["steps"])
        assert [step["state"] for step in closeup["steps"]].count("crashed") == 1
        assert closeup["steps"][-1]["times"] == data["scenarios"][scenario]["counted"][closeup["id"]]
        sent = next(row[5] for row in data["events"] if row[0] == closeup["id"])
        later = next(row[5] for row in data["events"] if row[5] > sent)
        assert sent < closeup["at"] < later  # the clock stops while this payment is the newest line
    # Count first: the place stays behind the line until the very end. Place first: it moves at once.
    assert [step["head"] for step in first["steps"]] == ["before", "before", "before", "before", "after"]
    assert [step["head"] for step in second["steps"]] == ["before", "after", "after", "after", "after"]
    assert [step["times"] for step in first["steps"]] == [None, 1, 1, 1, 2]
    assert [step["times"] for step in second["steps"]] == [None, None, None, None, 0]


def test_every_word_of_the_milestone_is_met_in_a_part_of_the_story():
    data = flow_data.page_data()
    words = {w["term"]: w["meaning"] for w in data["words"]}
    assert len(words) == 11 and words == flow_data.WORDS
    met = {term for chapter in data["chapters"] for term in chapter["words"]}
    assert met == set(words)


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
