"""Where Kafka and the store are, and how a run is kept apart from every other run.

A **space** is one named run. It has its own topic in Kafka, its own group of readers, and
its own schema in Postgres. Your own run is the space `m2`. The lab uses `m2_lab`, and every
test makes its own. So nothing you run can spoil anything else.

Kafka, Postgres and Grafana are started with: docker compose --profile m2 up -d
"""

import os
from dataclasses import dataclass
from pathlib import Path

MILESTONE_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]

KAFKA = os.environ.get("MARIGOLD_KAFKA", "localhost:9192,localhost:9193")
STORE = os.environ.get("MARIGOLD_STORE", "postgresql://marigold:marigold@localhost:5460/marigold")
PARTITIONS = 3
COPIES = 2  # every partition is kept on both brokers
COMMIT_EVERY = 50  # a reader commits its offset after this many messages


@dataclass(frozen=True)
class Space:
    name: str = "m2"

    @property
    def topic(self) -> str:
        """The topic the phones' messages are sent to."""
        return f"transactions.{self.name}"

    @property
    def group(self) -> str:
        """The consumer group of the readers that fill the dashboard."""
        return f"dashboard.{self.name}"

    @property
    def schema(self) -> str:
        """The schema in Postgres with the dashboard's two tables."""
        return self.name


def space(name: str | None = None) -> Space:
    return Space(name or os.environ.get("MARIGOLD_SPACE") or "m2")
