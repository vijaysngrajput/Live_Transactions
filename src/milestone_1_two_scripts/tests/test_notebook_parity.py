"""What the lab notebooks saved must equal what the production code and the answer key say."""

import json
from pathlib import Path

import nbformat
import pytest

from compare.compare import load_key
from generator import cases
from marigold_pipeline import log_file
from marigold_pipeline.reader import FileReader, ReaderCrashed

NOTEBOOKS = Path(__file__).resolve().parent.parent / "notebooks"
BY_HAND = NOTEBOOKS / "results" / "answer_key_by_hand.json"
CRASH = NOTEBOOKS / "results" / "answer_key_crash.json"


def test_there_are_eight_notebooks_and_each_was_run_without_an_error():
    notebooks = sorted(NOTEBOOKS.glob("*.ipynb"))
    assert [p.name[:2] for p in notebooks] == [f"{n:02d}" for n in range(1, 9)]
    for path in notebooks:
        cells = nbformat.read(path, as_version=4).cells
        code = [c for c in cells if c.cell_type == "code"]
        assert code and all(c.execution_count for c in code), path.name
        assert not [o for c in code for o in c.outputs if o.output_type == "error"], path.name
        text = "".join(c.source for c in cells)
        assert "## Where we are" in text and "What you now know" in text, path.name
        assert "Say it in an interview" in text, path.name


def test_no_notebook_needs_a_second_terminal_or_waits_for_ever():
    for path in sorted(NOTEBOOKS.glob("*.ipynb")):
        text = "".join(c.source for c in nbformat.read(path, as_version=4).cells if c.cell_type == "code")
        assert "serve_forever" not in text and "while True" not in text, path.name
        assert text.count("start_reader(") == text.count("stop_reader("), path.name


def test_the_answer_worked_out_by_hand_equals_the_answer_key():
    if not BY_HAND.exists():
        pytest.skip("Run notebook 2 first: it saves the answer worked out by hand.")
    saved, key = json.loads(BY_HAND.read_text()), load_key()
    for category, row in saved["by_category"].items():
        assert row == key["money_per_minute"][(f"2026-11-27T{saved['minute']}", category)]
    assert saved["wallet_balance_cents"] == key["wallet_balance"][saved["wallet"]]["balance_cents"]
    assert saved["payments"] == sum(c["payments"] for c in key["money_per_minute"].values())
    assert saved["paid_cents"] == sum(c["amount_cents"] for c in key["money_per_minute"].values())


def test_the_crash_made_by_hand_equals_the_production_reader(where):
    if not CRASH.exists():
        pytest.skip("Run notebook 7 first: it saves what the crash did.")
    saved = json.loads(CRASH.read_text())
    victim = saved["transaction_id"]
    assert victim in [t.transaction_id for t in cases.crash_transactions()]
    from generator.generate import lines

    upto = next(i for i, line in enumerate(lines()) if json.loads(line)["transaction_id"] == victim) + 1

    def between(event):
        if event["transaction_id"] == victim:
            raise ReaderCrashed(victim)

    def counted_after_a_crash(save_place: str) -> int:
        where.reset()
        for line in lines()[:upto]:
            log_file.append(where.events_file, line)
        with pytest.raises(ReaderCrashed):
            FileReader(where, save_place, between=between).read_new()
        reader = FileReader(where, save_place)
        reader.read_new()
        total = reader.store.db.execute("SELECT sum(transactions) FROM wallet_balance").fetchone()[0]
        reader.close()
        return total

    assert saved["count_first"] == {"counted": counted_after_a_crash("after"), "events": upto} == {"counted": 762, "events": 761}
    assert saved["place_first"] == {"counted": counted_after_a_crash("before"), "events": upto} == {"counted": 760, "events": 761}
