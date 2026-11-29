"""The reader: script 2. It reads one or more partitions of the topic, and adds up, once.

What milestone 2's reader did, and what this one does:

    milestone 2                              milestone 3
    count, then commit every 50              count and remember the id, in one store transaction;
                                             commit every 50, as before
    a message seen again is counted again    a message seen again changes nothing
    the store does not answer: crash         wait, try again, wait longer; give up after a minute
    a message that cannot be read: crash,    set it aside in the dead-letter queue, with the
      for ever                                 reason, and go on to the next one

The offset still goes to Kafka, and the count to Postgres. They are still two writes. But
the count no longer depends on the offset being right: the id decides.

For the lab, `guarantee` runs the same reader three ways, on the same drill:

    at-most-once    commit, then count       a crash loses what was committed and not counted
    at-least-once   count, then commit       milestone 2: a crash counts again
    exactly-once    count with the id        a crash counts nothing twice (the default)
"""

import json
import random
import re
import time
from collections.abc import Callable
from datetime import datetime, timezone

import psycopg
from confluent_kafka import (
    OFFSET_INVALID,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)

from marigold_pipeline.config import (
    COMMIT_EVERY,
    KAFKA,
    RETRY_FIRST_WAIT,
    RETRY_GIVE_UP_AFTER,
    RETRY_LONGEST_WAIT,
    STORE,
    Space,
)
from marigold_pipeline.store import Store, to_cents

FIELDS = ("transaction_id", "wallet_id", "kind", "amount", "sent_time")
KINDS = ("top_up", "payment", "refund")
AMOUNT = re.compile(r"^\d+(\.\d{1,2})?$")


class ReaderCrashed(Exception):
    """The reader stopped between its two lines. A drill raises this at a known transaction."""


class StoreDown(Exception):
    """The store did not answer for a whole minute. The reader stops, and says so."""


def nothing(*args, **details) -> None:
    pass


def check(value: bytes) -> tuple[dict | None, int, str]:
    """Can this message ever be counted? Returns (the event, its cents, "") or (None, 0, the reason).

    Nothing here is worth trying again: the same bytes give the same answer every time.
    """
    try:
        event = json.loads(value)
    except ValueError:
        return None, 0, "not valid JSON"
    if not isinstance(event, dict):
        return None, 0, "not valid JSON"
    for name in FIELDS:
        if not event.get(name):
            return None, 0, f"missing field: {name}"
    if event["kind"] not in KINDS:
        return None, 0, "unknown kind"
    if event["kind"] == "payment" and not event.get("merchant_category"):
        return None, 0, "missing field: merchant_category"
    if not AMOUNT.match(str(event["amount"])):
        return None, 0, "bad amount"
    return event, to_cents(event["amount"]), ""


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
        guarantee: str = "exactly-once",
        give_up_after: float = RETRY_GIVE_UP_AFTER,
    ):
        self.space, self.name, self.commit_every = space, name, commit_every
        self.between, self.watch, self.guarantee, self.give_up_after = between, watch, guarantee, give_up_after
        self.store = Store(STORE, space.schema, once=guarantee == "exactly-once")
        self.next_offset: dict[int, int] = {}  # per partition: the offset after the last message we dealt with
        self.uncommitted = 0
        self.set_aside = 0
        self.retries = 0
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA,
                "group.id": space.group,
                "client.id": name,
                "enable.auto.commit": False,  # we commit by hand
                "auto.offset.reset": "earliest",
                "partition.assignment.strategy": "range",
                "session.timeout.ms": 6000,
                "max.poll.interval.ms": 120000,  # a reader that waits a minute for the store is still alive
                **(settings or {}),
            }
        )
        self.dead_letters = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "client.id": f"{name}-dlq"})
        if partitions is None:
            self.consumer.subscribe([space.topic])
        else:
            self.consumer.assign([TopicPartition(space.topic, p) for p in partitions])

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
        event, cents, reason = check(record.value())
        if reason:
            self._set_aside(record, reason)
        elif self.guarantee == "at-most-once":
            self._moved(record)
            self.commit()                                         # 1. commit first
            self.between(event)                                   #    a crash here: lost
            self._count(event, cents, record)                     # 2. then count
            return
        else:
            self._count(event, cents, record)                     # 1. count (with the id, when exactly-once)
            self.between(event)                                   #    a crash here: read again, counted once
        self._moved(record)
        if self.uncommitted >= self.commit_every:
            self.commit()                                         # 2. commit the offset

    def _moved(self, record) -> None:
        self.next_offset[record.partition()] = record.offset() + 1
        self.uncommitted += 1

    def _count(self, event: dict, cents: int, record) -> None:
        """Count one transaction. If the store does not answer, wait and try again: the id makes it safe."""
        began, wait = time.monotonic(), RETRY_FIRST_WAIT
        while True:
            try:
                fresh = self.store.count(event, cents)
                break
            except (psycopg.OperationalError, psycopg.InterfaceError) as error:
                if time.monotonic() - began + wait > self.give_up_after:
                    raise StoreDown(f"the store did not answer for {self.give_up_after:.0f} seconds: {error}".strip()) from error
                self.retries += 1
                self.watch("retry", reader=self.name, wait=wait, error=str(error).splitlines()[0] if str(error) else "")
                time.sleep(wait)
                wait = min(wait * 2, RETRY_LONGEST_WAIT) * (1 + random.random() * 0.1)
                self.store.reconnect()  # the next try opens a new connection
        what = "counted" if fresh else "seen again"
        self.watch(what, event=event, partition=record.partition(), offset=record.offset(), reader=self.name)

    def _set_aside(self, record, reason: str) -> None:
        """A message that can never be counted goes to the dead-letter queue, as it came, with its reason."""
        headers = [
            ("reason", reason.encode()),
            ("partition", str(record.partition()).encode()),
            ("offset", str(record.offset()).encode()),
            ("set_aside_at", datetime.now(timezone.utc).isoformat(timespec="seconds").encode()),
        ]
        self.dead_letters.produce(self.space.dlq, record.value(), key=record.key(), headers=headers)
        if self.dead_letters.flush(30):
            raise KafkaException("the dead-letter queue did not take the message")  # never set aside and lose it
        self.set_aside += 1
        self.watch("set aside", reason=reason, partition=record.partition(), offset=record.offset(), reader=self.name)

    def commit(self) -> None:
        """Tell Kafka how far this reader has got. Only what was dealt with, never what was only fetched."""
        if not self.next_offset:
            return
        offsets = [TopicPartition(self.space.topic, p, o) for p, o in self.next_offset.items()]
        self.consumer.commit(offsets=offsets, asynchronous=False)
        self.watch("committed", offsets=dict(self.next_offset), reader=self.name)
        self.uncommitted = 0

    def assignment(self) -> list[int]:
        return sorted(tp.partition for tp in self.consumer.assignment())

    def caught_up(self) -> bool:
        """Has this reader dealt with everything that is in its partitions now?"""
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
            self.dead_letters.flush(10)
