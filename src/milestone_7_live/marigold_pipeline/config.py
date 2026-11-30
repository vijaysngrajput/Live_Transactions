"""Where Kafka, the registry, the store, the object store and Flink are, and how a run is kept apart.

A **space** is one named run: its own topic and dead-letter queue in Kafka, its own subject in the
registry, its own schema in Postgres, and its own folder of checkpoints in the object store. Your
own run is the space `m7`. The lab uses `m7_lab`, and every test makes its own.

This file is read in two places: on your computer, and inside the Flink cluster, where the job
runs. Inside the cluster, the containers reach each other by name: IN_CLUSTER.

Everything is started with: docker compose --profile m7 up -d
"""

import os
from dataclasses import dataclass
from pathlib import Path

MILESTONE_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = MILESTONE_DIR.parents[1]

KAFKA = os.environ.get("MARIGOLD_KAFKA", "localhost:9192,localhost:9193")
STORE = os.environ.get("MARIGOLD_STORE", "postgresql://marigold:marigold@localhost:5460/marigold")
REGISTRY = os.environ.get("MARIGOLD_REGISTRY", "http://localhost:8091")
OBJECT_STORE = os.environ.get("MARIGOLD_S3", "http://localhost:4566")
# the Flink screen, and its REST API
FLINK = os.environ.get("MARIGOLD_FLINK", "http://localhost:8081")
# the serving store, ClickHouse, over HTTP
CLICKHOUSE = os.environ.get("MARIGOLD_CLICKHOUSE", "http://localhost:8124")
JOBMANAGER = "marigold-flink-jm"  # the container a job is started from
BUCKET = "marigold-checkpoints"
PARTITIONS = 3
PARALLELISM = PARTITIONS  # copies of each operator: one source task per partition
CHECKPOINT_SECONDS = 5  # a checkpoint of the state and the offsets, this often
COPIES = 2

# The same places, as the job sees them from inside the cluster.
IN_CLUSTER = {
    "kafka": "kafka-1:19092,kafka-2:19092",
    "store": "postgresql://marigold:marigold@store:5432/marigold",
    "registry": "http://schema-registry:8081",
    "clickhouse": "http://clickhouse:8123",
}

# How long the job waits for a late event before it calls it late, in the event's own time.
WATERMARK_MINUTES = 5
# A phone cannot send something before it happens. More than this ahead, and its clock is wrong.
CLOCK_TOLERANCE_SECONDS = 60
# Sale day (planted cases 14 and 15 of the answer key): from 12:50 to 12:52, ten times the traffic,
# the extra payments all at one merchant, M18, The Lunch Room.
SALE_FROM, SALE_UNTIL = "2026-11-27T12:50:00", "2026-11-27T12:52:00"
SALE_TIMES = 10
HOT_MERCHANT = ("M18", "restaurant")
# Adding partitions while the stream runs: at this moment the topic goes from 3 to 6.
MORE_PARTITIONS_AT, MORE_PARTITIONS = "2026-11-27T12:40:00", 6
# The alert drill: the job is stopped this long, on the computer's clock, while the phones keep sending.
# At thirty times real speed, twenty seconds are ten minutes of the stream: far past the alert's one minute.
STOPPED_SECONDS = 20
# What on-call is promised, and when Grafana's two alerts fire (dashboard/provisioning/alerting/rules.yml
# says the same numbers; a test holds them equal):
BEHIND_ALERT_SECONDS = 60  # the job more than a minute of the stream behind the newest message sent
FRESH_PROMISE_SECONDS = (
    10  # the newest number on the board less than ten seconds old, while the run is live
)
# Each rule looks at the last 20 seconds of samples, every 10 seconds: once the job has caught up, the
# monitor keeps writing this long, so an alert can be seen to clear while the run is still live.
CLEARS_WITHIN_SECONDS = 45
# The spend alert of the risk team: more than this, spent by one wallet inside the window of event time.
SPEND_LIMIT_CENTS = 15000
SPEND_WINDOW_MINUTES = 5
# How long a key's state is kept, so a late event still finds its minute: the allowed lateness.
ALLOWED_LATENESS_HOURS = 2
# A partition with nothing for this long, in the stream's own time, no longer holds the watermark back.
IDLE_MINUTES = 5
# A payment that would take its wallet below zero waits this long for a top-up.
HOLD_SECONDS = 5


@dataclass(frozen=True)
class Space:
    name: str = "m7"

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
    def group(self) -> str:
        return f"dashboard.{self.name}"

    def checkpoints(self) -> str:
        """Where the job keeps its checkpoints and savepoints: in the object store, as Flink names S3."""
        return f"s3://{BUCKET}/{self.name}/flink"


def space(name: str | None = None) -> Space:
    return Space(name or os.environ.get("MARIGOLD_SPACE") or "m7")
