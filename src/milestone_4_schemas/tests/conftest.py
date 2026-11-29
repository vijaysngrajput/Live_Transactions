"""Every test gets its own space: its own topics, group and schema. No test touches `m4`, your own run.

The tests need Kafka and Postgres. If they are not running, every test is skipped, with one
line that says what to type.
"""

import json
import uuid
from pathlib import Path

import psycopg
import pytest

from marigold_pipeline import kafka_tools, registry
from marigold_pipeline.config import STORE, Space
from marigold_pipeline.store import make_tables

PROJECT_DIR = Path(__file__).resolve().parents[3]
START = "Kafka, Postgres or the schema registry is not running. From the project folder: docker compose --profile m4 up -d"


def pytest_collection_modifyitems(config, items):
    if kafka_tools.is_up() and registry.is_up():
        return
    for item in items:
        if "needs_nothing" not in item.keywords:
            item.add_marker(pytest.mark.skip(reason=START))


def pytest_configure(config):
    config.addinivalue_line("markers", "needs_nothing: this test runs with no Kafka and no Postgres")


@pytest.fixture
def where():
    """A space of its own, empty, and removed again after the test."""
    space = Space("t_" + uuid.uuid4().hex[:10])
    kafka_tools.reset(space)
    make_tables(STORE, space.schema, empty=True)
    yield space
    kafka_tools.delete_topic(space.topic)
    kafka_tools.delete_topic(space.dlq)
    kafka_tools.forget_group(space.group)
    registry.forget(space)
    with psycopg.connect(STORE, autocommit=True) as db:
        db.execute(f'DROP SCHEMA IF EXISTS "{space.schema}" CASCADE')


@pytest.fixture(scope="session")
def planted_cases() -> dict:
    cases = json.loads((PROJECT_DIR / "answer_key" / "planted_cases.json").read_text())
    return {case["case"]: case for case in cases["cases"]}


def message(transaction_id="W001-0001", kind="payment", amount="18.40", category="cafe", sent="2026-11-27T12:07:31.250"):
    return {
        "transaction_id": transaction_id,
        "wallet_id": transaction_id[:4],
        "kind": kind,
        "amount": amount,
        "merchant_id": "M06" if kind != "top_up" else "",
        "merchant_category": category if kind != "top_up" else "",
        "event_time": sent,
        "sent_time": sent,
    }
