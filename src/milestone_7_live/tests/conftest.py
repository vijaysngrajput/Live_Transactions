"""The quiet day is played once, in a fixed space of its own, `m7_pages`: the page tests and the quiet-day
tests read the same run. Each drill gets its own space: its own topics, schema, registry subject,
checkpoints and ClickHouse database, removed after it. No test touches `m7`.

The tests need the m7 containers: the Flink cluster and ClickHouse among them. If they are not running, every
test is skipped, with one line that says what to type. Each run plays the stream through the
Flink job: at thirty times real speed for a drill, about three and a half minutes, and more with its start and
its wait; the quiet day plays at fifty times, about two minutes, and shows each message as it is sent.

So `uv run pytest` plays the quiet day only: about two minutes. A test marked `drill` plays the stream
again, with its drill, and runs only with `--drills`: about thirty-five minutes in all, after a change to the job.
"""

import json
import time
import uuid
from pathlib import Path

import psycopg
import pytest

from marigold_pipeline import flink, kafka_tools, measure, objectstore, registry, serving
from marigold_pipeline.config import STORE, Space

PROJECT_DIR = Path(__file__).resolve().parents[3]
START = "Kafka, the registry, the object store, the Flink cluster, ClickHouse or Grafana is not running. From the project folder: docker compose --profile m7 up -d"
DRILLS = "a drill plays the whole stream again: uv run pytest --drills plays every drill, about thirty-five minutes"


def pytest_addoption(parser):
    parser.addoption(
        "--drills",
        action="store_true",
        help="also play every drill: about thirty-five minutes in all, after a change to the job",
    )


def _containers_up() -> bool:
    return (
        kafka_tools.is_up()
        and registry.is_up()
        and objectstore.is_up()
        and flink.is_up()
        and serving.is_up()
        and measure.grafana_is_up()
    )


def pytest_collection_modifyitems(config, items):
    up = None
    for item in items:
        if "needs_nothing" in item.keywords:
            continue
        if up is None:
            up = _containers_up()
        if not up:
            item.add_marker(pytest.mark.skip(reason=START))
        elif "drill" in item.keywords and not config.getoption("--drills"):
            item.add_marker(pytest.mark.skip(reason=DRILLS))


def pytest_terminal_summary(terminalreporter, config):
    skipped = [r for r in terminalreporter.stats.get("skipped", []) if DRILLS in str(r.longrepr)]
    if skipped:
        terminalreporter.write_line(f"{len(skipped)} drills not played: {DRILLS}")


def pytest_configure(config):
    config.addinivalue_line("markers", "needs_nothing: this test runs with no container at all")
    config.addinivalue_line(
        "markers", "drill: this test plays the whole stream again, with a drill: about five minutes"
    )


@pytest.fixture(scope="session")
def quiet(pytestconfig):
    """The quiet day, played once for every test that reads it: the same run the pages are built from.
    Each message is shown as it is sent, past pytest's capture, so the wait can be watched."""
    from marigold_pipeline import flow_data
    from marigold_pipeline.pipeline import shown

    capture = pytestconfig.pluginmanager.getplugin("capturemanager")

    def show(line: str) -> None:
        with capture.global_and_fixture_disabled():
            print(line, flush=True)

    began = time.monotonic()
    show(
        f"\n\nThe quiet day: 11:30 to 13:00, sent at {flow_data.QUIET_SPEED} times real speed, about two minutes."
        "\n  sent      transaction  kind       amount  merchant"
    )
    run = flow_data.quiet(sent=lambda message: show(shown(message)))
    show(
        f"Sent {run.sent} messages, and waited for Flink's last totals. {time.monotonic() - began:.0f} s in all.\n"
    )
    return run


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
