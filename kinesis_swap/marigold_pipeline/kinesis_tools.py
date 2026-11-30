"""Small helpers that talk to Kinesis itself: make a stream, delete it, find a key's shard, read the dead letters.

What each Kafka call of milestone 3 became:

    Kafka                                    Kinesis
    create_topics(3 partitions, 2 copies)    create_stream(ShardCount=3). No copies to choose: AWS keeps them
    delete_topics                            delete_stream
    list_topics().brokers  (is it up?)       list_streams
    a key's partition: murmur2 of the key    a key's shard: MD5 of the key, as a 128-bit number,
                                             inside one shard's range of hash keys
    forget a consumer group                  delete the lease table
"""

import hashlib
import json
import time
from functools import cache

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from marigold_pipeline.config import KEYS, KINESIS, REGION, SHARDS, STORE, Space
from marigold_pipeline.store import make_tables

HASH_KEYS = 2**128  # a hash key is a number from 0 to 2**128 - 1


@cache
def kinesis():
    return boto3.client("kinesis", endpoint_url=KINESIS, region_name=REGION, **KEYS)


@cache
def dynamodb():
    return boto3.client("dynamodb", endpoint_url=KINESIS, region_name=REGION, **KEYS)


def is_up(timeout: float = 3.0) -> bool:
    """Does the emulator answer? Used to say something helpful when Docker is not running."""
    quick = Config(connect_timeout=timeout, read_timeout=timeout, retries={"max_attempts": 1})
    try:
        boto3.client("kinesis", endpoint_url=KINESIS, region_name=REGION, config=quick, **KEYS).list_streams()
        return True
    except (BotoCoreError, ClientError):
        return False


def stream_exists(name: str) -> bool:
    try:
        kinesis().describe_stream_summary(StreamName=name)
        return True
    except kinesis().exceptions.ResourceNotFoundException:
        return False


def wait_active(name: str, seconds: float = 60) -> None:
    """A new stream, or a stream whose shards change, is ready again when it is ACTIVE."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if kinesis().describe_stream_summary(StreamName=name)["StreamDescriptionSummary"]["StreamStatus"] == "ACTIVE":
            return
        time.sleep(0.1)
    raise TimeoutError(f"The stream {name} did not become ACTIVE within {seconds:.0f} seconds.")


def delete_stream(name: str) -> None:
    if not stream_exists(name):
        return
    kinesis().delete_stream(StreamName=name, EnforceConsumerDeletion=True)
    while stream_exists(name):  # a deleted stream takes a moment to be gone
        time.sleep(0.1)


def make_stream(name: str, shards: int = SHARDS) -> None:
    """Create a stream. The emulator keeps records for 24 hours, as AWS does by default: long enough for a run."""
    kinesis().create_stream(StreamName=name, ShardCount=shards)
    wait_active(name)


def delete_leases(space: Space) -> None:
    """Delete the lease table, and with it every checkpoint: like forgetting a consumer group."""
    try:
        dynamodb().delete_table(TableName=space.leases)
    except dynamodb().exceptions.ResourceNotFoundException:
        pass


def reset(space: Space, shards: int = SHARDS) -> None:
    """Start a space from nothing: an empty stream, an empty dead-letter stream, no leases, empty tables."""
    delete_stream(space.stream)
    delete_stream(space.dlq)
    delete_leases(space)
    make_stream(space.stream, shards)
    make_stream(space.dlq, 1)
    make_tables(STORE, space.schema, empty=True)


def remove(space: Space) -> None:
    """Remove every trace of a space: both streams, the lease table and the Postgres schema."""
    import psycopg

    delete_stream(space.stream)
    delete_stream(space.dlq)
    delete_leases(space)
    with psycopg.connect(STORE, autocommit=True) as db:
        db.execute(f'DROP SCHEMA IF EXISTS "{space.schema}" CASCADE')


def shards(space_or_stream: Space | str) -> list[dict]:
    """Every shard of the stream, open and closed, in the order of their ids.

    No filter is passed: the emulator ignores ShardFilter and ExclusiveStartShardId (spike, 4.1),
    so we ask for all of them and sort them out here.
    """
    name = space_or_stream.stream if isinstance(space_or_stream, Space) else space_or_stream
    found, token = [], None
    while True:
        page = kinesis().list_shards(NextToken=token) if token else kinesis().list_shards(StreamName=name)
        found += page["Shards"]
        token = page.get("NextToken")
        if not token:
            return sorted(found, key=lambda s: s["ShardId"])


def is_open(shard: dict) -> bool:
    """A shard is closed once it was split or merged: its range of sequence numbers then has an end."""
    return "EndingSequenceNumber" not in shard["SequenceNumberRange"]


def hash_key(key: str) -> int:
    """Kinesis puts a record by the MD5 of its partition key, read as a 128-bit number."""
    return int(hashlib.md5(key.encode()).hexdigest(), 16)


def shard_for(space: Space, key: str) -> str:
    """The open shard a key goes to: the one whose range of hash keys holds MD5(key)."""
    point = hash_key(key)
    for shard in shards(space):
        low, high = int(shard["HashKeyRange"]["StartingHashKey"]), int(shard["HashKeyRange"]["EndingHashKey"])
        if is_open(shard) and low <= point <= high:
            return shard["ShardId"]
    raise LookupError(f"no open shard holds the key {key}")


def fraction(hash_key_text: str) -> float:
    """Where a hash key lies, from 0 to 1. For the drawing of the shards."""
    return int(hash_key_text) / HASH_KEYS


def dead_letters(space: Space) -> list[dict]:
    """Every message in the dead-letter stream, with the reason it was set aside."""
    found = []
    for shard in shards(space.dlq):
        iterator = kinesis().get_shard_iterator(StreamName=space.dlq, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        while iterator:
            got = kinesis().get_records(ShardIterator=iterator, Limit=1000)
            found += [json.loads(record["Data"]) for record in got["Records"]]
            if not got["Records"] and got.get("MillisBehindLatest", 0) == 0:
                break
            iterator = got.get("NextShardIterator")
    return found
