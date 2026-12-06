"""The quiet day is played once, in a fixed space of its own, `m7_pages`: the page tests and the quiet-day
tests read the same run. Each drill gets its own space: its own topics, schema, registry subject,
checkpoints and ClickHouse database, removed after it. No test touches `m7`.

The tests need the m7 containers: the Flink cluster and ClickHouse among them. If they are not running, every
test is skipped, with one line that says what to type. Each run plays the stream through the
Flink job at thirty times real speed: about three and a half minutes, and more with its start and its wait.
A test marked `drill` plays the stream again, with its drill: `-m "not drill"` keeps to the one quiet day.
"""

import json
import uuid
from pathlib import Path

import psycopg
import pytest

from marigold_pipeline import flink, kafka_tools, measure, objectstore, registry, serving
from marigold_pipeline.config import STORE, Space

PROJECT_DIR = Path(__file__).resolve().parents[3]
START = "Kafka, the registry, the object store, the Flink cluster, ClickHouse or Grafana is not running. From the project folder: docker compose --profile m7 up -d"


def pytest_collection_modifyitems(config, items):
    if (
        kafka_tools.is_up()
        and registry.is_up()
        and objectstore.is_up()
        and flink.is_up()
        and serving.is_up()
        and measure.grafana_is_up()
    ):
        return
    for item in items:
        if "needs_nothing" not in item.keywords:
            item.add_marker(pytest.mark.skip(reason=START))


def pytest_configure(config):
    config.addinivalue_line("markers", "needs_nothing: this test runs with no container at all")
    config.addinivalue_line(
        "markers", "drill: this test plays the whole stream again, with a drill: about five minutes"
    )


@pytest.fixture(scope="session")
def quiet():
    """The quiet day, played once for every test that reads it: the same run the pages are built from."""
    from marigold_pipeline import flow_data

    return flow_data.quiet()


def new_space() -> Space:
    return Space("t_" + uuid.uuid4().hex[:10])


def remove(space: Space) -> None:
    flink.cancel_all(f"marigold {space.name}")
    kafka_tools.delete_topic(space.topic)
    kafka_tools.delete_topic(space.dlq)
    registry.forget(space)
    objectstore.forget(space)
    serving.query(f"DROP DATABASE IF EXISTS {space.schema}")
    with psycopg.connect(STORE, autocommit=True) as db:
        db.execute(f'DROP SCHEMA IF EXISTS "{space.schema}" CASCADE')


@pytest.fixture(scope="session")
def planted_cases() -> dict:
    cases = json.loads((PROJECT_DIR / "answer_key" / "planted_cases.json").read_text())
    return {case["case"]: case for case in cases["cases"]}
