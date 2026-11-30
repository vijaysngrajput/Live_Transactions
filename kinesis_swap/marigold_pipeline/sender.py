"""The sender: script 1. It plays the phones, and sends each message to a Kinesis stream.

A stream is split into shards, as a Kafka topic is split into partitions. The wallet is the
**partition key**. Kinesis takes the MD5 of the key, a number from 0 to 2**128 - 1, and puts the
record in the shard whose range holds that number. So one wallet is always in one shard, and
order is kept only inside one shard, as on Kafka.

What changed from milestone 3's sender:

    Kafka                                    Kinesis
    produce(topic, value, key=wallet)        put_records(Records=[{Data, PartitionKey=wallet}]),
                                             at most 500 records in one call
    a background thread sends, flush waits   nothing in the background: a call sends its batch
    the broker answers per message, later    the answer to the call names each record's shard and
                                             sequence number, or an error code for that record
    the idempotent producer                  nothing like it. A record sent again is a second
                                             record. Only the reader's id check catches it
    the message carries the phone's time     no time of our own: Kinesis stamps the arrival time

One call can partly fail: some records are taken, some come back with an ErrorCode, such as
ProvisionedThroughputExceededException when a shard is over its limit. The sender sends only
those again. On this emulator that never happens (the spike, row 11), but the code is the same.

That is why one call never holds two records of the same wallet. AWS says put_records "doesn't
guarantee the ordering of records": if a wallet's top-up failed and its payment, in the same call,
was taken, the top-up sent again would land after the payment. So a wallet's next record waits
for the next call, and a call is sent again until every record in it is taken.

`fmt="json"` sends milestone 3's message, one line of JSON. `fmt="avro"` writes each message as
milestone 5's sender does: the registry's header, then Avro in schema version 2. So the jobs of
milestones 5 and 6 decode it with their own code, unchanged.
"""

import json
import time

from generator.play import Sent
from marigold_pipeline.config import BATCH, Space
from marigold_pipeline.kinesis_tools import kinesis

AVRO_VERSION = 2  # the version milestone 5's pipeline sends, and the one its job reads with


class Sender:
    def __init__(self, space: Space, fmt: str = "json", linger: float | None = None):
        self.space, self.stream, self.fmt, self.linger = space, space.stream, fmt, linger
        self.sent = 0  # records Kinesis has taken
        self.calls = 0  # put_records calls
        self.resent = 0  # records sent again because their entry came back with an ErrorCode
        self.shard_of: dict[str, str] = {}  # transaction_id -> the shard Kinesis put it in
        self.sequence_of: dict[str, str] = {}  # transaction_id -> its sequence number in that shard
        self.per_shard: dict[str, int] = {}  # shard -> records put in it (a message sent twice counts twice)
        self.waiting: list[tuple[str, dict]] = []  # (transaction_id, the record) not sent yet
        self.since = 0.0
        if fmt == "avro":
            self._avro()

    def _avro(self) -> None:
        """Milestone 5's serialiser: register the schema under the stream's subject, then write with its id."""
        from confluent_kafka.schema_registry.avro import AvroSerializer

        from marigold_pipeline import registry, schemas

        registry.register(self.space, AVRO_VERSION)
        self.serializer = AvroSerializer(
            registry.client(),
            schemas.text(AVRO_VERSION),
            conf={"auto.register.schemas": False, "use.latest.version": False},
        )

    def encode(self, text: str) -> bytes:
        """The message as bytes. In Avro, text that is not JSON is sent as it is: it has no schema at all."""
        if self.fmt != "avro":
            return text.encode()
        from confluent_kafka.serialization import MessageField, SerializationContext

        try:
            event = json.loads(text)
        except ValueError:
            return text.encode()  # a phone that cut its message off
        # The context names the stream where milestone 5 named the topic: the subject is "<stream>-value".
        return self.serializer(event, SerializationContext(self.stream, MessageField.VALUE))

    def send(self, message: Sent) -> None:
        """Keep the message for the next call. The wallet is the partition key."""
        if not self.waiting:
            self.since = time.monotonic()
        self.waiting.append((message.transaction_id, {"Data": self.encode(message.text), "PartitionKey": message.wallet_id}))
        if len(self.waiting) >= BATCH or (self.linger is not None and time.monotonic() - self.since >= self.linger):
            self.flush()

    def flush(self) -> None:
        """Send everything kept so far: at most 500 records a call, one record per wallet a call.

        A call is sent again, its failed records only, until all of it is taken. Only then does the
        next call go, so a wallet's records reach their shard in the order the phone sent them.
        """
        while self.waiting:
            batch, later, wallets = [], [], set()
            for transaction_id, record in self.waiting:
                key = record["PartitionKey"]
                if len(batch) < BATCH and key not in wallets:
                    batch.append((transaction_id, record))
                else:
                    later.append((transaction_id, record))  # its wallet already has a record in this call
                wallets.add(key)  # a wallet whose record waits keeps its later records waiting too
            self.waiting = later
            wait = 0.1
            while batch:
                answer = kinesis().put_records(StreamName=self.stream, Records=[record for _, record in batch])
                self.calls += 1
                failed = []
                for (transaction_id, record), result in zip(batch, answer["Records"]):
                    if "ErrorCode" in result:
                        failed.append((transaction_id, record))
                    else:
                        self.shard_of[transaction_id] = result["ShardId"]
                        self.per_shard[result["ShardId"]] = self.per_shard.get(result["ShardId"], 0) + 1
                        self.sequence_of[transaction_id] = result["SequenceNumber"]
                        self.sent += 1
                if failed:  # only these go again, after a short wait that doubles
                    self.resent += len(failed)
                    time.sleep(wait)
                    wait = min(wait * 2, 2.0)
                batch = failed

def send_fixed(space: Space, text: str) -> dict:
    """Put a fixed message back: one record to the main stream, its wallet the key. Refused if it still cannot be counted.

    The dead-letter stream is read by a person, not by the pipeline. The fixed message is counted
    once, because the reader's id check decides, not the stream it came from.
    """
    from marigold_pipeline.reader import check

    event, _, reason = check(text.encode())
    if reason:
        raise ValueError(f"still cannot be counted: {reason}")
    kinesis().put_record(StreamName=space.stream, Data=json.dumps(event).encode(), PartitionKey=event["wallet_id"])
    return event
