"""Every test gets its own space: its own topics, schema, registry subject and checkpoints. No test touches `m5`.

The tests need Kafka, Postgres, the schema registry and the object store. If they are not
running, every test is skipped, with one line that says what to type. Spark runs on this
computer: the first test that needs it starts it, once.
"""

import json
import uuid
from pathlib import Path

import psycopg
import pytest

from marigold_pipeline import kafka_tools, objectstore, registry
from marigold_pipeline.config import STORE, Space

PROJECT_DIR = Path(__file__).resolve().parents[3]
START = "Kafka, Postgres, the schema registry or the object store is not running. From the project folder: docker compose --profile m5 up -d"


def pytest_collection_modifyitems(config, items):
    if kafka_tools.is_up() and registry.is_up() and objectstore.is_up():
        return
    for item in items:
        if "needs_nothing" not in item.keywords and "needs_spark" not in item.keywords:
            item.add_marker(pytest.mark.skip(reason=START))


def pytest_configure(config):
    config.addinivalue_line("markers", "needs_nothing: this test runs with no container at all")
    config.addinivalue_line(
        "markers", "needs_spark: this test needs Spark on this computer, and no container"
    )


def new_space() -> Space:
    return Space("t_" + uuid.uuid4().hex[:10])


def remove(space: Space) -> None:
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
