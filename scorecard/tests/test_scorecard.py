"""The scorecard file and its page: every value is measured, or it is marked as an estimate."""

import re

from scorecard import build


def test_the_page_holds_exactly_what_the_file_holds():
    assert build.page_data() == build.load_json(), "Run: uv run python -m scorecard page"


def test_six_factors_and_seven_milestones():
    card = build.load_json()
    assert [f["id"] for f in card["factors"]] == ["correct", "fresh", "fast", "survives", "cost", "effort"]
    assert [m["milestone"] for m in card["milestones"]] == list(range(1, 8))
    assert [m["milestone"] for m in card["milestones"] if m["built"]] == sorted(build.MEASURERS)


def test_every_built_milestone_has_every_factor_and_says_what_is_still_wrong():
    card = build.load_json()
    for milestone in card["milestones"]:
        if not milestone["built"]:
            continue
        rows = [r for r in card["rows"] if r["milestone"] == milestone["milestone"]]
        assert {r["factor"] for r in rows} == {f["id"] for f in card["factors"]}
        assert milestone["better"] and milestone["worse"] and milestone["still_wrong"]
        assert str(milestone["milestone"]) in card["measured"]


def test_a_number_is_measured_or_it_is_an_estimate_with_its_page_and_date():
    for row in build.load_json()["rows"]:
        assert row["kind"] in ("measured", "estimate", "not_applicable"), row["label"]
        assert row["note"], row["label"]
        if row["kind"] == "measured":
            assert row["value"] is not None and row["command"].startswith("uv run "), row["label"]
        if row["kind"] == "estimate":
            assert row["link"].startswith("https://") and re.fullmatch(r"\d{4}-\d\d-\d\d", row["date"]), row["label"]
        if row["kind"] == "not_applicable":
            assert row["value"] is None, row["label"]
    cloud = [r for r in build.load_json()["rows"] if r["name"] == "cloud"]
    assert cloud and all(r["kind"] == "estimate" for r in cloud)  # a laptop cannot measure a cloud bill


def test_the_page_is_one_self_contained_file():
    html = build.PAGE.read_text(encoding="utf-8")
    assert not re.search(r'(src|href)="https?://', html)
    assert "<script src" not in html and "<link " not in html
