"""Where Kafka and the store are, and how a run is kept apart from every other run.

A **space** is one named run. It has its own topic in Kafka, its own group of readers, and
its own schema in Postgres. Your own run is the space `m4`. The lab uses `m4_lab`, and every
test makes its own. So nothing you run can spoil anything else.

A space has a second topic, the dead-letter queue, and from milestone 4 a subject in the schema registry.

Kafka, Postgres and Grafana are started with: docker compose --profile m4 up -d
"""

import os
from dataclasses import dataclass
from pathlib import Path

MILESTONE_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]

KAFKA = os.environ.get("MARIGOLD_KAFKA", "localhost:9192,localhost:9193")
STORE = os.environ.get("MARIGOLD_STORE", "postgresql://marigold:marigold@localhost:5460/marigold")
REGISTRY = os.environ.get("MARIGOLD_REGISTRY", "http://localhost:8091")
PARTITIONS = 3
COPIES = 2  # every partition is kept on both brokers
COMMIT_EVERY = 50  # a reader commits its offset after this many messages

# Trying the store again. The wait doubles each time, with a little chance in it, up to a cap.
RETRY_FIRST_WAIT = 0.2  # seconds
RETRY_LONGEST_WAIT = 5.0
RETRY_GIVE_UP_AFTER = 60.0  # seconds in all; then the reader stops, and says why

GUARANTEES = ("at-most-once", "at-least-once", "exactly-once")


@dataclass(frozen=True)
class Space:
    name: str = "m4"

    @property
    def topic(self) -> str:
        """The topic the phones' messages are sent to."""
        return f"transactions.{self.name}"

    @property
    def dlq(self) -> str:
        """The dead-letter queue: messages that can never be counted, set aside with their reason."""
        return f"transactions.{self.name}.dlq"

    @property
    def subject(self) -> str:
        """The name the message's schema is kept under in the registry: every version of it."""
        return f"{self.topic}-value"

    @property
    def group(self) -> str:
        """The consumer group of the readers that fill the dashboard."""
        return f"dashboard.{self.name}"

    @property
    def schema(self) -> str:
        """The schema in Postgres with the dashboard's two tables."""
        return self.name


def space(name: str | None = None) -> Space:
    return Space(name or os.environ.get("MARIGOLD_SPACE") or "m4")
