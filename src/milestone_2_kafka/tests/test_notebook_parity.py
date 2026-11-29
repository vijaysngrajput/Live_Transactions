"""What the lab notebooks saved must equal what the production code says."""

import json
from pathlib import Path

import nbformat
import pytest

from generator import play as stream
from marigold_pipeline import kafka_tools
from marigold_pipeline.reader import KafkaReader
from marigold_pipeline.sender import Sender

NOTEBOOKS = Path(__file__).resolve().parent.parent / "notebooks"
THE_KEY = NOTEBOOKS / "results" / "answer_key_the_key.json"
COMMIT = NOTEBOOKS / "results" / "answer_key_commit.json"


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
        assert "## Where we are" in text and "What you now know" in text, path.name
        assert "Say it in an interview" in text, path.name


@pytest.mark.needs_nothing
def test_no_notebook_leaves_a_reader_or_a_stopped_broker_behind():
    for path in sorted(NOTEBOOKS.glob("*.ipynb")):
        text = "".join(c.source for c in nbformat.read(path, as_version=4).cells if c.cell_type == "code")
        assert "while True" not in text, path.name
        assert text.count("start_reader(") <= text.count("stop_reader("), path.name
        assert text.count('docker("stop"') == text.count('docker("start"'), path.name


def test_what_notebook_3_saved_about_the_key_is_what_the_sender_does(where):
    if not THE_KEY.exists():
        pytest.skip("Run notebook 3 first: it saves where the two messages of wallet W090 went.")
    saved = json.loads(THE_KEY.read_text())
    day = stream.stream()
    for keyed in (False, True):
        kafka_tools.reset(where)
        sender = Sender(where, keyed)
        for message in day:
            sender.send(message)
        sender.flush()
        found = [sender.partition_of["W090-0003"], sender.partition_of["W090-0004"]]
        if keyed:
            assert found == [saved["partition_with_key"]] * 2
            assert [sum(1 for p in sender.partition_of.values() if p == n) for n in range(3)] == saved["sizes"] == [602, 485, 474]
        else:
            assert found == saved["partitions_no_key"] and found[0] != found[1]
    assert saved["lowest_no_key_cents"] == -3460


def test_what_notebook_5_saved_about_the_commit_is_what_the_reader_does(where):
    if not COMMIT.exists():
        pytest.skip("Run notebook 5 first: it saves the lag and the count after a crash.")
    saved = json.loads(COMMIT.read_text())
    sender = Sender(where)
    for message in stream.stream()[:120]:
        sender.send(message)
    sender.flush()
    reader = KafkaReader(where, partitions=(0, 1, 2), commit_every=50)
    reader.read_new()
    assert sum(row["lag"] for row in kafka_tools.lag(where)) == saved["lag_after_120"] == 20
    reader.close(commit=False)
    again = KafkaReader(where, partitions=(0, 1, 2), commit_every=50)
    assert again.read_new() == 20
    again.close()
    assert saved["counted_after_the_crash"] == 140
