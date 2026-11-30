"""Where Kinesis, the store and the registry are, and how a run is kept apart from every other run.

A **space** is one named run, as in milestone 3. On Kinesis it has:

    stream          transactions.{name}        the phones' messages, in 3 shards
    dead letters    transactions.{name}.dlq    a second stream, one shard: messages set aside
    lease table     dashboard.{name}           a DynamoDB table: which reader has which shard,
                                               and how far it has got (the checkpoint)
    schema          {name}                     the dashboard's tables in Postgres

The page run is the space `k_pages`. Every test makes its own, named `k_t_` and ten letters.

Kinesis and DynamoDB here are an emulator, Floci, in the container `marigold-s3`. Start it with
Postgres and the registry, from the project folder:  docker compose --profile m5 up -d
"""

import os
from dataclasses import dataclass
from pathlib import Path

MILESTONE_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = MILESTONE_DIR.parent  # kinesis_swap/ sits in the project folder, one level up from src/<milestone>

KINESIS = os.environ.get("MARIGOLD_KINESIS", "http://localhost:4566")  # Floci: Kinesis, DynamoDB and S3 at one address
KINESIS_IN_DOCKER = "http://object-store:4566"  # the same emulator, as a container on the compose network sees it
REGION = "us-east-1"
KEYS = {"aws_access_key_id": "test", "aws_secret_access_key": "test"}  # the emulator takes any key
STORE = os.environ.get("MARIGOLD_STORE", "postgresql://marigold:marigold@localhost:5460/marigold")
REGISTRY = os.environ.get("MARIGOLD_REGISTRY", "http://localhost:8091")  # for the Avro stream the engines read

SHARDS = 3  # the same number as milestone 3's partitions
COMMIT_EVERY = 50  # a reader writes its checkpoint after this many messages: Kafka's commit, same number
BATCH = 500  # put_records takes at most 500 records in one call
READ_LIMIT = 200  # get_records gives at most this many records per call: milestone 3's consume(200)
LEASE_SECONDS = 10.0  # a lease not renewed for this long is free for another reader to take

# Trying the store again. The wait doubles each time, with a little chance in it, up to a cap.
RETRY_FIRST_WAIT = 0.2  # seconds
RETRY_LONGEST_WAIT = 5.0
RETRY_GIVE_UP_AFTER = 60.0  # seconds in all; then the reader stops, and says why

GUARANTEES = ("at-most-once", "at-least-once", "exactly-once")


@dataclass(frozen=True)
class Space:
    name: str = "k_pages"

    @property
    def stream(self) -> str:
        """The stream the phones' messages are sent to."""
        return f"transactions.{self.name}"

    @property
    def dlq(self) -> str:
        """The dead-letter stream: messages that can never be counted, set aside with their reason."""
        return f"transactions.{self.name}.dlq"

    @property
    def leases(self) -> str:
        """The lease table: one row per shard, with its owner and its checkpoint."""
        return f"dashboard.{self.name}"

    @property
    def subject(self) -> str:
        """The registry subject of the Avro messages, named after the stream as milestone 5 names it after the topic."""
        return f"{self.stream}-value"

    @property
    def schema(self) -> str:
        """The schema in Postgres with the dashboard's tables."""
        return self.name

    @property
    def arn(self) -> str:
        """The stream's full name in AWS. The emulator's account is twelve zeros."""
        return f"arn:aws:kinesis:{REGION}:000000000000:stream/{self.stream}"


def space(name: str | None = None) -> Space:
    return Space(name or os.environ.get("MARIGOLD_SPACE") or "k_pages")
