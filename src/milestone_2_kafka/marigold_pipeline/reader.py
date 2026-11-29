"""The reader: script 2. It reads one or more partitions of the topic, and adds up.

It is the reader of milestone 1 with Kafka in place of the file:

    milestone 1                         milestone 2
    the events file                     a partition of a topic
    the place, a number of bytes        the offset, a number of messages
    reader.place, a file of our own     Kafka keeps it for us, per consumer group
    save the place after every line     commit the offset after every 50 messages

The two lines are still two writes to two places: the count goes to Postgres, the offset goes
to Kafka. So a crash still falls between them. Now it costs more than one transaction: every
message counted since the last commit is read again.
"""

import json
from collections.abc import Callable

from confluent_kafka import OFFSET_INVALID, Consumer, KafkaError, KafkaException, TopicPartition

from marigold_pipeline.config import COMMIT_EVERY, KAFKA, STORE, Space
from marigold_pipeline.store import Store


class ReaderCrashed(Exception):
    """The reader stopped between its two lines. A drill raises this at a known transaction."""


class BadMessage(Exception):
    """A message that is not valid JSON. This reader has no answer to it, so it stops."""


def nothing(*args, **details) -> None:
    pass


class KafkaReader:
    def __init__(
        self,
        space: Space,
        name: str = "reader-1",
        partitions: tuple[int, ...] | None = None,
        commit_every: int = COMMIT_EVERY,
        between: Callable = nothing,
        watch: Callable = nothing,
        settings: dict | None = None,
    ):
        self.space, self.name, self.commit_every = space, name, commit_every
        self.between, self.watch = between, watch
        self.store = Store(STORE, space.schema)
        self.next_offset: dict[int, int] = {}  # per partition: the offset after the last message we counted
        self.uncommitted = 0
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA,
                "group.id": space.group,
                "client.id": name,
                "enable.auto.commit": False,  # we commit by hand, after we have counted
                "auto.offset.reset": "earliest",  # a group with no committed offset starts at the beginning
                "partition.assignment.strategy": "range",
                "session.timeout.ms": 6000,  # a reader that is silent for six seconds is taken for dead
                **(settings or {}),
            }
        )
        if partitions is None:
            self.consumer.subscribe([space.topic])  # join the group: Kafka hands out the partitions
        else:
            self.consumer.assign([TopicPartition(space.topic, p) for p in partitions])  # take these, and no others

    def read_new(self, wait: float = 0.3) -> int:
        """Read until this reader has caught up with the end of its partitions. Returns how many."""
        done = 0
        while True:
            batch = self.consumer.consume(num_messages=200, timeout=wait)
            for record in batch:
                if record.error():
                    if record.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(record.error())
                self._one(record)
                done += 1
            if not batch and self.caught_up():
                return done

    def _one(self, record) -> None:
        try:
            event = json.loads(record.value())
        except ValueError as error:
            raise BadMessage(f"partition {record.partition()}, offset {record.offset()}: not valid JSON") from error
        self.store.count(event)                                   # 1. count
        self.watch("counted", event=event, partition=record.partition(), offset=record.offset(), reader=self.name)
        self.next_offset[record.partition()] = record.offset() + 1
        self.uncommitted += 1
        self.between(event)                                       #    a crash here: read again from the last commit
        if self.uncommitted >= self.commit_every:
            self.commit()                                         # 2. commit the offset

    def commit(self) -> None:
        """Tell Kafka how far this reader has counted. Only what was counted, never what was only fetched."""
        if not self.next_offset:
            return
        offsets = [TopicPartition(self.space.topic, p, o) for p, o in self.next_offset.items()]
        self.consumer.commit(offsets=offsets, asynchronous=False)
        self.watch("committed", offsets=dict(self.next_offset), reader=self.name)
        self.uncommitted = 0

    def assignment(self) -> list[int]:
        return sorted(tp.partition for tp in self.consumer.assignment())

    def caught_up(self) -> bool:
        """Has this reader counted everything that is in its partitions now?"""
        assigned = self.consumer.assignment()
        if not assigned:
            return False
        for tp in assigned:
            _, end = self.consumer.get_watermark_offsets(tp, timeout=10, cached=False)
            at = self.next_offset.get(tp.partition)
            if at is None:
                at = self.consumer.position([tp])[0].offset
                if at == OFFSET_INVALID:
                    at = max(self.consumer.committed([tp], timeout=10)[0].offset, 0)
            if at < end:
                return False
        return True

    def close(self, commit: bool = True) -> None:
        """A tidy stop commits first. A crash does not get to: use commit=False."""
        try:
            if commit:
                self.commit()
        finally:
            self.consumer.close()
            self.store.close()
