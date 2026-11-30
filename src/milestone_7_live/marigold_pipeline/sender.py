"""The sender: script 1. It plays the phones, and writes each message in Avro, in a registered schema.

What changed from milestone 3: a message is no longer a line of JSON. It is written in Avro,
a binary format with no field names in it, and it starts with the id of the schema it was
written in. A reader fetches that schema from the registry, once, and can then read it.

The app team ships a new version of the message with a **release**: the sender registers the
new version first. If the registry refuses it, the release is stopped, and the sender goes on
in the version it had. No message is ever written in a shape the registry did not accept.

The key is still the wallet, and the sender is still an idempotent producer.
"""

import json
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from generator.play import Sent
from marigold_pipeline import registry, schemas
from marigold_pipeline.config import KAFKA, PARTITIONS, Space


class Sender:
    def __init__(
        self,
        space: Space,
        keyed: bool = True,
        acks: str = "all",
        settings: dict | None = None,
        version: int = 1,
    ):
        self.space, self.topic, self.keyed, self.sent = space, space.topic, keyed, 0
        self.undelivered: list[tuple[str, str]] = []  # (transaction_id, why): Kafka refused it
        self.partition_of: dict[str, int] = {}
        self.offset_of: dict[
            str, tuple[int, int]
        ] = {}  # transaction_id -> (partition, offset), for freshness
        self.refused: list[int] = []  # versions the registry refused
        self.producer = Producer(
            {
                "bootstrap.servers": KAFKA,
                "acks": acks,
                "enable.idempotence": acks == "all",
                "partitioner": "murmur2_random",
                "linger.ms": 5,
                **(settings or {}),
            }
        )
        self.version = 0
        self.release(version)

    def release(self, version: int) -> bool:
        """Ship a new version of the message: register it first. Returns False if the registry refused it."""
        try:
            registry.register(self.space, version)
        except registry.ReleaseRefused:
            self.refused.append(version)
            return False
        self.version = version
        self.serializer = AvroSerializer(
            registry.client(),
            schemas.text(version),
            conf={"auto.register.schemas": False, "use.latest.version": False},
        )
        return True

    def encode(self, text: str) -> bytes:
        """A message of the app, as JSON, written in Avro in the current version. Text that is not JSON is sent as it is."""
        try:
            event = json.loads(text)
        except ValueError:
            return text.encode()  # a phone that cut its message off: it has no schema at all
        return self.serializer(event, SerializationContext(self.topic, MessageField.VALUE))

    def send(self, message: Sent) -> None:
        def delivered(error, record, transaction_id=message.transaction_id):
            if error is None:
                self.partition_of[transaction_id] = record.partition()
                self.offset_of[transaction_id] = (record.partition(), record.offset())
            else:  # Kafka refused it, after its own retries: say so, never lose it in silence
                self.undelivered.append((transaction_id, str(error)))

        value, when = self.encode(message.text), kafka_timestamp(message.sent_time)
        if self.keyed:
            self.producer.produce(
                self.topic,
                value,
                key=message.wallet_id.encode(),
                timestamp=when,
                on_delivery=delivered,
            )
        else:
            self.producer.produce(
                self.topic,
                value,
                partition=self.sent % PARTITIONS,
                timestamp=when,
                on_delivery=delivered,
            )
        self.sent += 1
        self.producer.poll(0)

    def flush(self) -> None:
        left = self.producer.flush(30)
        if left:
            raise RuntimeError(f"{left} messages were still not delivered after 30 seconds")
        if self.undelivered:
            first, error = self.undelivered[0]
            raise RuntimeError(
                f"Kafka refused {len(self.undelivered)} messages; the first, {first}: {error}"
            )


def kafka_timestamp(sent_time: datetime) -> int:
    """The Kafka timestamp of a message: its sent_time read as UTC, as the job reads the same text.

    The stream's times carry no zone. Read as local time here and as UTC in the job, the monitor's
    "how far behind" would be off by the laptop's zone: 5.5 hours in India, and always zero.
    """
    return int(sent_time.replace(tzinfo=timezone.utc).timestamp() * 1000)
