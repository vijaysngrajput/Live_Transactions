"""The flow page and the recap page must never show a number that the code did not produce.

Building the pages' data plays the stream seven times through Kafka, so these tests take
about a minute. The data is built once for the whole file.
"""

import re

import pytest

from generator.generate import messages
from marigold_pipeline import flow_data


@pytest.fixture(scope="module")
def built() -> dict:
    return flow_data.build()


def test_the_flow_page_holds_exactly_what_the_code_produces_now(built):
    assert flow_data.page_data() == built, (
        "milestone_2_flow.html is out of date. Run: uv run python -m marigold_pipeline.flow_data"
    )


def test_the_recap_page_holds_exactly_what_the_code_produces_now(built):
    page = flow_data.recap_page_data()
    assert page == flow_data.build_recap(tests=page["numbers"]["tests"]), (
        "milestone_2_recap.html is out of date. Run: uv run python -m marigold_pipeline.flow_data"
    )


@pytest.mark.needs_nothing
def test_the_five_places_are_named_in_the_fixed_order():
    html = flow_data.PAGE.read_text(encoding="utf-8")
    places = [html.index(f'aria-label="{name}"') for name in ("Phones", "Transport", "Processor", "Store", "Dashboard")]
    assert places == sorted(places)
    assert flow_data.page_data()["strips"] == ["Dead-letter queue", "Schema registry", "State and checkpoints", "Monitoring"]


def test_the_page_plays_the_real_stream_with_the_partition_kafka_gave_each_message(built):
    real = list(messages())
    assert len(built["events"]) == len(real) == 1561
    for row, t in zip(built["events"], real, strict=True):
        assert row[:3] == [t.transaction_id, t.kind[0], t.amount_cents] and row[7] in (0, 1, 2)
    by_wallet: dict[str, set] = {}
    for row in built["events"]:
        by_wallet.setdefault(row[0][:4], set()).add(row[7])
    assert all(len(found) == 1 for found in by_wallet.values())  # one wallet, one partition
    assert [sum(1 for row in built["events"] if row[7] == p) for p in range(3)] == [602, 485, 474]


@pytest.mark.needs_nothing
def test_the_story_shows_why_kafka_before_kafka_and_its_own_faults_after():
    chapters = flow_data.page_data()["chapters"]
    assert [c["id"] for c in chapters] == ["was", "disk", "busy", "team", "kafka", "answers", "no_key", "key", "crash", "broken"]
    assert [c["scene"] for c in chapters[:4]] == ["file", "file", "file2", "file2"]  # the file breaks before Kafka is shown
    assert all(c["scene"] == "kafka" for c in chapters[4:])
    for chapter in chapters:
        if chapter["mode"] == "closeup":
            for step in chapter["steps"]:
                lanes = flow_data.page_data()["scenes"][chapter["scene"]]["lanes"]
                assert step["caption"] and len(step["tapes"]) == lanes and len(step["readers"]) == lanes
                assert all(len(strip["cells"]) == 8 for strip in step["tapes"])


def test_every_number_of_the_why_is_from_this_project(built):
    why = flow_data.why()
    plain = [m for m in flow_data.stream.stream(()) if m.sent_time.strftime("%H:%M") < "12:30"]
    assert why["lines"] == len(plain) == 975 and why["all"] == 1561 and why["two_readers_count"] == 2 * 1561
    assert (why["one_reader_holds"], why["one_reader_falls_at"]) == (
        flow_data.measured(1, "holds")["value"], flow_data.measured(1, "falls_behind_at")["value"],
    )  # fmt: skip
    assert why["broker_lost"] == flow_data.measured(2, "stop_broker")["lost"] == 0
    assert why["three_readers"] > why["one_reader"]
    assert why["risk_read"] == why["sent"] == 1562  # a second group reads everything, from its own place
    disk, busy, team, answers = (c["steps"] for c in built["chapters"][1:4] + built["chapters"][5:6])
    assert disk[-1]["shows"]["value"] == "975" and busy[2]["shows"]["value"] == "3,122"
    assert answers[2]["shows"]["value"] == "1,562" and team[0]["names"] == ["DASHBOARD", "RISK TEAM"]


def test_the_close_ups_say_what_the_real_runs_did(built):
    facts = flow_data.facts()
    no_key, key, crash, broken = (c["steps"] for c in built["chapters"][6:])
    assert "-$34.60" in no_key[2]["caption"] and no_key[2]["shows"]["value"] == "-$34.60"
    assert no_key[4]["shows"]["value"] == str(len(facts["no_key"]["run"].below_zero))
    assert key[4]["shows"]["value"] == "0" and "never below zero" in key[3]["shows"]["sub"]
    assert [c["read_again"] for c in facts["crash"]["crashes"]] == [6, 23, 33]
    assert crash[4]["shows"]["value"] == "33"  # the close-up shows the biggest of the three crashes
    assert sum(c["read_again"] for c in facts["crash"]["crashes"]) == facts["crash"]["run"].result["doubled"] - 1 == 62
    assert broken[4]["shows"]["value"] == str(facts["broken"]["run"].never_counted) == "254"


@pytest.mark.needs_nothing
def test_every_word_on_the_page_is_a_word_of_the_milestone():
    data = flow_data.page_data()
    words = {w["term"]: w["meaning"] for w in data["words"]}
    assert len(words) == 13 and words == flow_data.WORDS
    assert {term for chapter in data["chapters"] for term in chapter["words"]} <= set(words)


def test_the_recap_counts_are_real(built, request):
    recap = flow_data.recap_page_data()
    numbers = recap["numbers"]
    assert numbers["notebooks"] == len(list((flow_data.MILESTONE_DIR / "notebooks").glob("0*.ipynb"))) == 8
    assert numbers["words"] == 13 and numbers["sent"] == 1562
    assert [(r["lost"], r["doubled"]) for r in recap["runs"]] == [(0, 1), (0, 1), (0, 1), (0, 1), (0, 63), (0, 13), (254, 145)]
    assert recap["order"]["lowest_no_key"] == "-$34.60" and recap["order"]["below_key"] == 0
    assert recap["crash"]["doubled"] == 62 and recap["join"]["doubled"] == 12 and recap["broken"]["lost"] == 254
    assert len(recap["quiz"]) == 3 and len(recap["learned"]) == 5
    assert {r["factor"] for r in recap["scorecard"]} == {"correct", "fresh", "fast", "survives", "cost", "effort"}
    if not request.config.args or request.config.args == ["tests"]:  # the whole suite is running
        assert numbers["tests"] == request.session.testscollected


@pytest.mark.needs_nothing
def test_each_page_is_one_self_contained_file():
    for page in (flow_data.PAGE, flow_data.RECAP_PAGE):
        html = page.read_text(encoding="utf-8")
        assert not re.search(r'(src|href)="https?://(?!docs\.astral\.sh)', html), page.name
        assert "<script src" not in html and "<link " not in html, page.name
        assert html.count('<script type="application/json" id="page-data">') == 1, page.name
