"""The sender: script 1. It plays the phones, and sends each message to a Kafka topic.

A topic is split into partitions. Each partition is its own log, like the events file of
milestone 1. The sender decides which partition a message goes to, and it has two ways:

    with a key       the wallet is the key. Kafka's rule sends the same key to the same
                     partition, every time. So one wallet is always in one partition.
    with no key      the messages are spread over the partitions, one after another.
                     One wallet's messages end up in all of them.

Order is kept only inside one partition. That is why the key matters.

From milestone 3 the sender is an idempotent producer. When a broker's answer is lost, the
sender sends again. Kafka gives the sender an id and numbers its messages, so the broker keeps
the message once. This stops a duplicate made by the sender. It does nothing for the payment
the app sends twice: that arrives as two messages, and only the reader's id check catches it.
"""

from confluent_kafka import Producer

from generator.play import Sent
from marigold_pipeline.config import KAFKA, PARTITIONS, Space


class Sender:
    def __init__(self, space: Space, keyed: bool = True, acks: str = "all", settings: dict | None = None):
        self.topic, self.keyed, self.sent = space.topic, keyed, 0
        self.partition_of: dict[str, int] = {}  # transaction_id -> the partition Kafka put it in
        self.producer = Producer(
            {
                "bootstrap.servers": KAFKA,
                "acks": acks,  # "all": wait until every copy that is in sync has the message
                "enable.idempotence": acks == "all",  # the broker keeps a message once, even when the sender retries
                "partitioner": "murmur2_random",  # the same rule as Kafka's own Java client
                "linger.ms": 5,
                **(settings or {}),
            }
        )

    def send(self, message: Sent) -> None:
        def delivered(error, record, transaction_id=message.transaction_id):
            if error is None:
                self.partition_of[transaction_id] = record.partition()

        when = int(message.sent_time.timestamp() * 1000)
        if self.keyed:
            self.producer.produce(self.topic, message.text.encode(), key=message.wallet_id.encode(), timestamp=when, on_delivery=delivered)
        else:
            # No key. Kafka would spread the messages itself, in a way that changes from run to run.
            # We take the partitions in turn, so that everybody gets the same numbers.
            self.producer.produce(self.topic, message.text.encode(), partition=self.sent % PARTITIONS, timestamp=when, on_delivery=delivered)
        self.sent += 1
        self.producer.poll(0)

    def flush(self) -> None:
        """Wait until Kafka has confirmed every message sent so far."""
        self.producer.flush(30)
