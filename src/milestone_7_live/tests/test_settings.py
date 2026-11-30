"""Settings that must agree across files: checked with no container at all."""

import re
from datetime import datetime, timezone
from pathlib import Path

import pytest

from marigold_pipeline.config import BEHIND_ALERT_SECONDS, FRESH_PROMISE_SECONDS
from marigold_pipeline.sender import kafka_timestamp

pytestmark = pytest.mark.needs_nothing
RULES = (
    Path(__file__).resolve().parents[3] / "dashboard" / "provisioning" / "alerting" / "rules.yml"
)


def test_grafana_s_two_alerts_use_the_thresholds_of_config():
    text = RULES.read_text()
    found = dict(re.findall(r"uid: (marigold-\w+).*?params: \[(\d+)\]", text, re.S))
    assert found == {
        "marigold-behind": str(BEHIND_ALERT_SECONDS),
        "marigold-stale": str(FRESH_PROMISE_SECONDS),
    }


def test_the_kafka_timestamp_reads_the_sent_time_as_utc_as_the_job_does():
    sent = datetime(2026, 11, 27, 12, 20)
    assert kafka_timestamp(sent) == int(
        datetime(2026, 11, 27, 12, 20, tzinfo=timezone.utc).timestamp() * 1000
    )
