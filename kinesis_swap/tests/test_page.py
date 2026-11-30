"""The page holds exactly what the runs, the scorecard and the documentation give, and its words are in the glossary."""

import pytest

from marigold_pipeline import facts, page_data
from marigold_pipeline.config import PROJECT_DIR

pytestmark = pytest.mark.needs_nothing


def test_the_page_holds_exactly_what_the_code_produces():
    assert page_data.page_data() == page_data.build(), "Run: uv run python -m marigold_pipeline page"


def test_every_row_from_the_documentation_has_its_page_and_the_day_it_was_read():
    rows = facts.WORDS + facts.LIMITS + facts.PRICES + facts.CARRIERS
    for row in rows:
        urls = [v for k, v in row.items() if k.endswith("url")]
        assert urls and all(u.startswith("https://") for u in urls), row
        assert row["read_on"] == facts.READ_ON


def test_the_emulator_is_set_beside_the_write_limit_of_one_shard():
    # the page draws limits[0] beside the emulator's own numbers
    assert page_data.build()["limits"][0]["limit"] == "Write, per shard"


def test_every_new_word_is_in_the_glossary_with_the_same_meaning():
    glossary = (PROJECT_DIR / "GLOSSARY.md").read_text()
    section = glossary.split("## The comparison page: Kafka and Kinesis")[1]
    for word in facts.WORDS_NEW:
        assert f"| **{word['word']}** | {word['meaning']} |" in section, word["word"]
    assert section.count("| **") == len(facts.WORDS_NEW)


def test_the_kafka_side_comes_from_the_scorecard_and_every_run_on_kinesis_is_on_the_page():
    built = page_data.build()
    results = page_data.json.loads(page_data.RESULTS.read_text())
    assert [r["id"] for r in built["swap"]["runs"]] == [r["id"] for r in results["runs"]] + ["stop_the_broker"]
    assert all(r["kafka"] is None or r["kafka"]["from"].startswith("milestone ") for r in built["swap"]["runs"])
