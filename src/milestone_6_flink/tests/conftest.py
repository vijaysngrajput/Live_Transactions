"""Each pipeline test gets its own space: its own topics, schema, registry subject and checkpoints,
removed after it. Two use a fixed space of their own: the page test plays the quiet day in `m6_pages`,
and the container drills use `m6_drill`. No test touches `m6`.

The tests need the m6 containers, the Flink cluster among them. If they are not running, every
test is skipped, with one line that says what to type. Each run plays the stream through the
Flink job at thirty times real speed: about three and a half minutes.
"""

import json
import uuid
from pathlib import Path

import psycopg
import pytest

from marigold_pipeline import flink, kafka_tools, objectstore, registry
from marigold_pipeline.config import STORE, Space

PROJECT_DIR = Path(__file__).resolve().parents[3]
START = "Kafka, the registry, the object store or the Flink cluster is not running. From the project folder: docker compose --profile m6 up -d"


def pytest_collection_modifyitems(config, items):
    if kafka_tools.is_up() and registry.is_up() and objectstore.is_up() and flink.is_up():
        return
    for item in items:
        if "needs_nothing" not in item.keywords:
            item.add_marker(pytest.mark.skip(reason=START))


def pytest_configure(config):
    config.addinivalue_line("markers", "needs_nothing: this test runs with no container at all")


def new_space() -> Space:
    return Space("t_" + uuid.uuid4().hex[:10])


def remove(space: Space) -> None:
    flink.cancel_all(f"marigold {space.name}")
    kafka_tools.delete_topic(space.topic)
    kafka_tools.delete_topic(space.dlq)
    registry.forget(space)
    objectstore.forget(space)
    with psycopg.connect(STORE, autocommit=True) as db:
        db.execute(f'DROP SCHEMA IF EXISTS "{space.schema}" CASCADE')


@pytest.fixture(scope="session")
def planted_cases() -> dict:
    cases = json.loads((PROJECT_DIR / "answer_key" / "planted_cases.json").read_text())
    return {case["case"]: case for case in cases["cases"]}
