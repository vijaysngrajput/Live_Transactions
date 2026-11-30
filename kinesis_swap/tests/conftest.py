"""Every test gets its own space: its own streams, lease table and schema. No test touches `k_pages`, the page's run.

The tests need the emulator and Postgres. If either is not running, every test is skipped, with
one line that says what to type. Tests marked `needs_nothing` run anyway.
"""

import json
import uuid
from pathlib import Path

import psycopg
import pytest

from marigold_pipeline import kinesis_tools
from marigold_pipeline.config import STORE, Space

PROJECT_DIR = Path(__file__).resolve().parents[2]
START = "The emulator or Postgres is not running. From the project folder: docker compose --profile m5 up -d"


def _store_is_up() -> bool:
    try:
        with psycopg.connect(STORE, connect_timeout=3):
            return True
    except psycopg.Error:
        return False


def pytest_collection_modifyitems(config, items):
    if kinesis_tools.is_up() and _store_is_up():
        return
    for item in items:
        if "needs_nothing" not in item.keywords:
            item.add_marker(pytest.mark.skip(reason=START))


def pytest_configure(config):
    config.addinivalue_line("markers", "needs_nothing: this test runs with no emulator and no Postgres")


@pytest.fixture
def where():
    """A space of its own, empty, and removed again after the test."""
    space = Space("k_t_" + uuid.uuid4().hex[:10])
    kinesis_tools.reset(space)
    yield space
    kinesis_tools.remove(space)
    try:
        from marigold_pipeline import registry

        registry.forget(space)  # only there when a test sent Avro
    except Exception:
        pass


@pytest.fixture(scope="session")
def planted_cases() -> dict:
    cases = json.loads((PROJECT_DIR / "answer_key" / "planted_cases.json").read_text())
    return {case["case"]: case for case in cases["cases"]}
