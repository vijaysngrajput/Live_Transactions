"""Where Kafka, the registry, the store and the object store are, and how a run is kept apart.

A **space** is one named run: its own topic and dead-letter queue in Kafka, its own subject in the
registry, its own schema in Postgres, and its own folder of checkpoints in the object store. Your
own run is the space `m5`. The lab uses `m5_lab`, and every test makes its own.

Everything is started with: docker compose --profile m5 up -d
"""

import os
from dataclasses import dataclass
from pathlib import Path

MILESTONE_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]

KAFKA = os.environ.get("MARIGOLD_KAFKA", "localhost:9192,localhost:9193")
STORE = os.environ.get("MARIGOLD_STORE", "postgresql://marigold:marigold@localhost:5460/marigold")
REGISTRY = os.environ.get("MARIGOLD_REGISTRY", "http://localhost:8091")
OBJECT_STORE = os.environ.get("MARIGOLD_S3", "http://localhost:4566")  # an emulated S3: Floci
BUCKET = "marigold-checkpoints"
PARTITIONS = 3
COPIES = 2

# How long the job waits for a late event, in the event's own time. A phone four minutes offline
# must still land in its own minute; a phone forty minutes offline is past it.
WATERMARK = "5 minutes"
# How often the job starts a micro-batch when it runs on your computer's clock.
TRIGGER = "2 seconds"
# A phone cannot send something before it happens. More than this ahead, and its clock is wrong.
CLOCK_TOLERANCE_SECONDS = 60


@dataclass(frozen=True)
class Space:
    name: str = "m5"

    @property
    def topic(self) -> str:
        return f"transactions.{self.name}"

    @property
    def dlq(self) -> str:
        return f"transactions.{self.name}.dlq"

    @property
    def subject(self) -> str:
        return f"{self.topic}-value"

    @property
    def schema(self) -> str:
        return self.name

    @property
    def group(self) -> str:  # not used by Spark: it keeps its own offsets, in the checkpoint
        return f"dashboard.{self.name}"

    def checkpoint(self, query: str) -> str:
        """Where a query keeps its offsets and its state: in the object store, not on this machine."""
        return f"s3a://{BUCKET}/{self.name}/{query}"


def space(name: str | None = None) -> Space:
    return Space(name or os.environ.get("MARIGOLD_SPACE") or "m5")
