"""The reader: script 2. It reads one or more shards of the stream, and adds up, once.

This is milestone 3's checking reader. The check, the count with the id, the retry and the
dead letters are the same. Only the part that talks to the stream changed:

    Kafka                                       Kinesis
    the group hands out partitions              the reader takes leases in its own DynamoDB table
    consume(200)                                get_records(Limit=200) on each shard's iterator,
                                                then follow NextShardIterator
    caught up: position = end of the log        caught up: no records, and MillisBehindLatest 0
    commit the offset of the NEXT message       checkpoint the sequence number of the LAST record
                                                dealt with, in the lease row
    a rebalance takes partitions away           another reader steals a lease. This reader finds
                                                out when its renewal or checkpoint is refused
    headers on the dead-letter message          no headers on a record: the reason goes in a
                                                small JSON envelope, with the bytes inside it

The offset still goes to one place and the count to another. They are still two writes. But
the count does not depend on the checkpoint being right: the id decides.

A shard that is split is closed: its last records are still there, and then it ends. Its two
children take the new records. A reader finishes the parent first, writes SHARD_END, and only
then starts on the children. So a wallet's records are still counted in the order they were sent.

`guarantee` runs the same reader three ways, on the same drill, as in milestone 3:

    at-most-once    checkpoint, then count   a crash loses what was checkpointed and not counted
    at-least-once   count, then checkpoint   a crash counts again
    exactly-once    count with the id        a crash counts nothing twice (the default)
"""

import base64
import json
import math
import random
import re
import time
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timezone

import psycopg

from marigold_pipeline import kinesis_tools
from marigold_pipeline.config import (
    COMMIT_EVERY,
    LEASE_SECONDS,
    READ_LIMIT,
    RETRY_FIRST_WAIT,
    RETRY_GIVE_UP_AFTER,
    RETRY_LONGEST_WAIT,
    STORE,
    Space,
)
from marigold_pipeline.leases import SHARD_END, TRIM_HORIZON, LeaseLost, Leases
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


class KinesisReader:
    def __init__(
        self,
        space: Space,
        name: str = "reader-1",
        shards: tuple[str, ...] | None = None,
        commit_every: int = COMMIT_EVERY,
        between: Callable = nothing,
        watch: Callable = nothing,
        guarantee: str = "exactly-once",
        give_up_after: float = RETRY_GIVE_UP_AFTER,
        parent_first: bool = True,
    ):
        """`shards` names the shards this reader reads, one each in the team of three. None: take
        leases from the table, and share them with the other readers, as a consumer group does."""
        self.space, self.name, self.commit_every = space, name, commit_every
        self.between, self.watch, self.guarantee, self.give_up_after = between, watch, guarantee, give_up_after
        self.parent_first, self.fixed = parent_first, shards is not None
        self.kinesis = kinesis_tools.kinesis()
        self.store = Store(STORE, space.schema, once=guarantee == "exactly-once")
        self.leases = Leases(space)
        self.iterator: dict[str, str] = {}  # per shard held: where the next get_records starts
        self.last: dict[str, str] = {}  # per shard: the last sequence number dealt with, not checkpointed yet
        self.ever: set[str] = set()  # every shard this reader has held
        self.ended: set[str] = set()  # shards this reader read to their end
        self.uncommitted = 0
        self.set_aside = 0
        self.retries = 0
        self.renewed = 0.0
        self.leases.sync()
        for shard in shards or ():
            self._open(shard)
        if not self.fixed:
            self._balance()

    # ---- leases: which shards are mine

    def _start(self, shard: str, row: dict) -> None:
        """Start reading a shard from its checkpoint: just after the last record dealt with."""
        if row["checkpoint"] == SHARD_END:  # a split shard, finished before: go on to its children
            self.ended.add(shard)
            self._children(shard)
            return
        if row["checkpoint"] == TRIM_HORIZON:
            found = self.kinesis.get_shard_iterator(StreamName=self.space.stream, ShardId=shard, ShardIteratorType="TRIM_HORIZON")
        else:
            found = self.kinesis.get_shard_iterator(
                StreamName=self.space.stream, ShardId=shard, ShardIteratorType="AFTER_SEQUENCE_NUMBER", StartingSequenceNumber=row["checkpoint"]
            )
        self.iterator[shard] = found["ShardIterator"]
        self.ever.add(shard)
        self.watch("took", reader=self.name, shard=shard, checkpoint=row["checkpoint"])

    def _open(self, shard: str) -> None:
        self._start(shard, self.leases.take(shard, self.name))

    def _drop(self, shard: str) -> None:
        """Another reader has this shard now. Stop reading it. What was not checkpointed, it reads again."""
        self.iterator.pop(shard, None)
        self.last.pop(shard, None)
        self.watch("lost", reader=self.name, shard=shard)

    def _renew(self) -> None:
        for shard in list(self.iterator):
            try:
                self.leases.renew(shard, self.name)
            except LeaseLost:
                self._drop(shard)
        self.renewed = time.monotonic()

    def _balance(self) -> None:
        """For a reader in a group: take the leases nobody holds, then take one from the busiest reader if we have too few."""
        self.leases.sync()
        rows, now = self.leases.rows(), self.leases.clock()
        done = {r["shard"] for r in rows if r["checkpoint"] == SHARD_END}
        for r in rows:
            free = not r["owner"] or r["owner"] == self.name or r["expires_at"] < now
            if r["shard"] not in done and r["shard"] not in self.iterator and free and (not r["parent"] or r["parent"] in done):
                try:
                    self._open(r["shard"])
                except LeaseLost:
                    pass  # another reader was quicker
        rows = self.leases.rows()
        work = [r for r in rows if r["checkpoint"] != SHARD_END]
        live = [r for r in work if r["owner"] and r["owner"] != self.name and r["expires_at"] >= now]
        readers = {r["owner"] for r in live} | {self.name}
        fair = math.ceil(len(work) / len(readers))  # each reader's fair share, rounded up
        if len(self.iterator) < fair and live:
            busiest, holds = Counter(r["owner"] for r in live).most_common(1)[0]
            if holds > fair:
                taken = max((r for r in live if r["owner"] == busiest), key=lambda r: r["shard"])
                try:
                    self._start(taken["shard"], self.leases.steal(taken["shard"], self.name, taken["counter"]))
                    self.watch("stole", reader=self.name, shard=taken["shard"], owner=busiest)
                except LeaseLost:
                    pass

    def shards(self) -> list[str]:
        """The shards this reader holds now."""
        return sorted(self.iterator)

    # ---- reading

    def read_new(self) -> int:
        """Read until this reader has caught up with the end of its shards. Returns how many."""
        done = 0
        if self.fixed:
            self._renew()
        else:
            self._renew()
            self._balance()
        while True:
            if time.monotonic() - self.renewed > LEASE_SECONDS / 3:
                self._renew()
            if not self.parent_first:
                self._children_now()
            quiet = True
            for shard in list(self.iterator):
                if shard not in self.iterator:
                    continue  # a checkpoint for another shard was refused in this pass, and dropped this one too
                got = self.kinesis.get_records(ShardIterator=self.iterator[shard], Limit=READ_LIMIT)
                for record in got["Records"]:
                    if shard not in self.iterator:
                        break  # the lease was lost in the middle of this batch: the new owner reads the rest
                    self._one(shard, record)
                    done += 1
                if shard not in self.iterator:
                    quiet = False
                    continue
                if got["Records"] or got.get("MillisBehindLatest", 0) > 0:
                    quiet = False
                self.iterator[shard] = got.get("NextShardIterator")
                if self.iterator[shard] is None:  # a closed shard, read to its end
                    self._shard_ended(shard, got.get("ChildShards") or [])
                    quiet = False
            if quiet:
                return done

    def _shard_ended(self, shard: str, children: list[dict]) -> None:
        """The parent is done: checkpoint everything, mark it SHARD_END, then start on its children."""
        self.commit()
        if shard not in self.iterator:
            return  # its last checkpoint was refused: the lease is someone else's, and commit said so
        del self.iterator[shard]
        try:
            self.leases.checkpoint(shard, self.name, SHARD_END)
        except LeaseLost:
            self.watch("lost", reader=self.name, shard=shard)
            return
        self.ended.add(shard)
        self.watch("shard ended", reader=self.name, shard=shard)
        self._children(shard, [c["ShardId"] for c in children])

    def _children(self, parent: str, named: list[str] | None = None) -> None:
        found = named or [s["ShardId"] for s in kinesis_tools.shards(self.space) if s.get("ParentShardId") == parent]
        for child in found:
            if child in self.iterator or child in self.ended:
                continue
            self.leases.ensure(child, parent)
            try:
                self._open(child)
            except LeaseLost:
                pass  # in a group, another reader may have taken it first

    def _children_now(self) -> None:
        """Only to show what goes wrong: start on a split shard's children at once, before the parent is done."""
        for shard in kinesis_tools.shards(self.space):
            if shard.get("ParentShardId") in self.ever and shard["ShardId"] not in self.iterator and shard["ShardId"] not in self.ended:
                self.leases.ensure(shard["ShardId"], shard["ParentShardId"])
                self._open(shard["ShardId"])

    def _one(self, shard: str, record: dict) -> None:
        event, cents, reason = check(record["Data"])
        if reason:
            self._set_aside(shard, record, reason)
        elif self.guarantee == "at-most-once":
            self._moved(shard, record)
            self.commit()                                         # 1. checkpoint first
            self.between(event)                                   #    a crash here: lost
            self._count(event, cents, shard, record)              # 2. then count
            return
        else:
            self._count(event, cents, shard, record)              # 1. count (with the id, when exactly-once)
            self.between(event)                                   #    a crash here: read again, counted once
        self._moved(shard, record)
        if self.uncommitted >= self.commit_every:
            self.commit()                                         # 2. checkpoint

    def _moved(self, shard: str, record: dict) -> None:
        self.last[shard] = record["SequenceNumber"]
        self.uncommitted += 1

    def _count(self, event: dict, cents: int, shard: str, record: dict) -> None:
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
        self.watch(what, event=event, shard=shard, sequence=record["SequenceNumber"], reader=self.name)

    def _set_aside(self, shard: str, record: dict, reason: str) -> None:
        """A message that can never be counted goes to the dead-letter stream, as it came, with its reason.

        A Kinesis record has no headers. So the reason and the place travel in a small JSON
        envelope, and the bytes of the message go inside it, in base64.
        """
        envelope = {
            "reason": reason,
            "shard_id": shard,
            "sequence_number": record["SequenceNumber"],
            "partition_key": record["PartitionKey"],
            "set_aside_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "data_b64": base64.b64encode(record["Data"]).decode(),
        }
        # No try here: if the dead-letter stream does not take it, the reader stops. Never set aside and lose it.
        self.kinesis.put_record(StreamName=self.space.dlq, Data=json.dumps(envelope).encode(), PartitionKey=record["PartitionKey"])
        self.set_aside += 1
        self.watch("set aside", reason=reason, shard=shard, sequence=record["SequenceNumber"], reader=self.name)

    def commit(self) -> None:
        """Write the checkpoints: how far this reader has got. Only what was dealt with, never what was only fetched."""
        if not self.last:
            return
        written = {}
        for shard, sequence in list(self.last.items()):
            try:
                self.leases.checkpoint(shard, self.name, sequence)
                written[shard] = sequence
            except LeaseLost:
                self._drop(shard)  # refused: another reader holds this shard now
        self.last.clear()
        self.uncommitted = 0
        if written:
            self.watch("committed", checkpoints=written, reader=self.name)

    def close(self, commit: bool = True) -> None:
        """A tidy stop checkpoints first and gives its leases back. A crash does neither: use commit=False."""
        try:
            if commit:
                self.commit()
                for shard in list(self.iterator):
                    self.leases.release(shard, self.name)
        finally:
            self.store.close()
