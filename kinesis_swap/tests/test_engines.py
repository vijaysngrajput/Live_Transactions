"""Milestones 5 and 6 on Kinesis: each job, with only its source swapped, counts what it counted on Kafka.

The two engine tests are slow: Spark about five minutes, Flink about three and a half. They are
marked `engines`, and a plain `uv run pytest` leaves them out. Run them with:

    uv run pytest -m engines

Spark needs the connector jar (./download_jars.sh). Flink needs its cluster:
docker compose --profile m6 up -d
"""

import json
import subprocess

import pytest

from marigold_pipeline import engines, flink, schemas


def _scorecard(milestone: int) -> list[dict]:
    return [r for r in json.loads(engines.SCORECARD.read_text())["rows"] if r["milestone"] == milestone and r["factor"] == "correct"]


def _cleaned(where):
    engines.forget_checkpoints(where)


@pytest.mark.engines
def test_spark_on_kinesis_counts_what_milestone_5_counted_on_kafka(where):
    # here, not at the top: importing the job loads PySpark
    from marigold_pipeline.spark_job import CONNECTOR

    if not CONNECTOR.exists():
        pytest.skip("No Spark connector jar: run ./download_jars.sh")
    stopped = engines.make_room()
    try:
        row = engines.run_spark(where)
    finally:
        engines.give_back(stopped)
        _cleaned(where)
    kafka = engines._kafka_side(5)
    assert {k: row[k] for k in kafka} == kafka
    # what was set aside is the phone with the wrong clock, and every one reached the dead-letter stream
    assert set(row["set_aside_reasons"]) == {"contract: " + schemas.CLOCK_RULE}
    assert row["in_dead_letter_stream"] == row["set_aside"] > 0


@pytest.mark.engines
def test_flink_on_kinesis_counts_what_milestone_6_counted_on_kafka(where):
    if not flink.is_up():
        pytest.skip("The Flink cluster is not running: docker compose --profile m6 up -d")
    mounted = subprocess.run(["docker", "exec", flink.JOBMANAGER, "test", "-s", flink.JAR.removeprefix("file://")], capture_output=True)
    if mounted.returncode != 0:
        pytest.skip("The Flink cluster cannot see kinesis_swap/jars/: run ./download_jars.sh, then recreate the two Flink containers")
    try:
        row = engines.run_flink(where)
    finally:
        _cleaned(where)
    kafka = engines._kafka_side(6)
    assert {k: row[k] for k in kafka} == kafka
    lost = next(r for r in _scorecard(6) if r["name"] == "lost")
    assert row["late"] == lost["late"]  # the same two payments kept late, as on Kafka
    assert row["corrected"] == lost["corrected"]  # the same two events counted when they were sent
    assert row["restarts"] == 0


@pytest.mark.needs_nothing
def test_a_failed_engine_gets_no_numbers(tmp_path, monkeypatch):
    monkeypatch.setattr(engines, "RESULTS", tmp_path / "results.json")
    (tmp_path / "results.json").write_text(json.dumps({"runs": [1, 2], "engines": {"flink": {"kept": True}}}))
    engines.save("spark", engines.describe("spark", None, "it broke"))
    found = json.loads((tmp_path / "results.json").read_text())
    assert found["runs"] == [1, 2] and found["engines"]["flink"] == {"kept": True}
    assert found["engines"]["spark"]["kinesis"] is None
    assert "it broke" in found["engines"]["spark"]["note"]
