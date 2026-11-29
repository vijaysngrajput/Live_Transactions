"""What the lab notebooks saved must equal what the production code says."""

import json
from pathlib import Path

import nbformat
import pytest

from drills import plan
from marigold_pipeline.pipeline import play

NOTEBOOKS = Path(__file__).resolve().parent.parent / "notebooks"


@pytest.mark.needs_nothing
def test_there_are_eight_notebooks_and_each_was_run_without_an_error():
    notebooks = sorted(NOTEBOOKS.glob("*.ipynb"))
    assert [p.name[:2] for p in notebooks] == [f"{n:02d}" for n in range(1, 9)]
    for path in notebooks:
        cells = nbformat.read(path, as_version=4).cells
        code = [c for c in cells if c.cell_type == "code"]
        assert code and all(c.execution_count for c in code), path.name
        assert not [o for c in code for o in c.outputs if o.output_type == "error"], path.name
        text = "".join(c.source for c in cells)
        assert "## Where we are" in text and "What you now know" in text and "Say it in an interview" in text, path.name


@pytest.mark.needs_nothing
def test_no_notebook_leaves_the_store_stopped():
    for path in sorted(NOTEBOOKS.glob("*.ipynb")):
        text = "".join(c.source for c in nbformat.read(path, as_version=4).cells if c.cell_type == "code")
        assert text.count('docker("stop"') == text.count('docker("start"'), path.name


def test_the_three_guarantees_of_notebook_1_are_what_the_code_does(where):
    saved = json.loads((NOTEBOOKS / "results" / "answer_key_guarantees.json").read_text())
    for row in saved:
        run = play(drill=plan.crash_the_reader(), where=where, guarantee=row["guarantee"])
        assert (run.result["lost"], run.result["doubled"]) == (row["lost"], row["counted twice"]), row["guarantee"]


def test_the_replay_of_notebook_5_is_what_the_code_does(where):
    saved = json.loads((NOTEBOOKS / "results" / "answer_key_replay.json").read_text())
    run = play(drill=plan.a_broken_message(), where=where, replay_fixed=True)
    assert [run.result["lost"], run.result["doubled"]] == saved["after_one_fix"] == [0, 0]
