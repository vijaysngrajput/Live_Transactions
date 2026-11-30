"""The lease table: which reader has which shard, and how far it has got. Kinesis's consumer group.

Kafka keeps a consumer group for you: it hands out the partitions and stores each one's committed
offset. Kinesis has nothing like that. The Kinesis Client Library, the reader library AWS gives
for Java, keeps a table of its own in DynamoDB, with one row per shard. This is that table, made
by hand, with the same idea:

    shard_id     the shard
    owner        the reader that holds the lease now. Empty when nobody does
    checkpoint   the sequence number of the LAST record dealt with. TRIM_HORIZON: nothing yet.
                 SHARD_END: the shard was split, and every record in it was dealt with
    counter      goes up on every change of owner and every renewal
    expires_at   a lease that is not renewed by then is free for any reader to take
    parent       the shard this one was split from, if any

One difference from Kafka, and an easy one to get wrong: Kafka commits the offset of the NEXT
message to read. The lease keeps the LAST sequence number dealt with, and a reader starts again
AFTER_SEQUENCE_NUMBER that number.

Every write is conditional, so two readers can never both think they hold one shard:

    take         only if the lease has no owner, is mine already, or has expired
    steal        only if the counter is still the one I read: a reader that joins takes one
                 lease from the busiest reader, as the Kinesis Client Library does
    renew        only if I am still the owner
    checkpoint   only if I am still the owner. A reader that lost its lease is refused, and
                 must stop reading that shard: the new owner reads it from the last checkpoint
"""

import time

from marigold_pipeline.config import LEASE_SECONDS, Space
from marigold_pipeline.kinesis_tools import dynamodb, shards

TRIM_HORIZON = "TRIM_HORIZON"  # nothing dealt with yet: start at the oldest record
SHARD_END = "SHARD_END"  # every record of a closed shard was dealt with: go on to its children


class LeaseLost(Exception):
    """This reader no longer holds the lease: another reader took it."""


def _row(item: dict) -> dict:
    return {
        "shard": item["shard_id"]["S"],
        "owner": item.get("owner", {}).get("S", ""),
        "checkpoint": item["checkpoint"]["S"],
        "counter": int(item["counter"]["N"]),
        "expires_at": float(item.get("expires_at", {}).get("N", "0")),
        "parent": item.get("parent", {}).get("S", ""),
    }


class Leases:
    def __init__(self, space: Space, seconds: float = LEASE_SECONDS, clock=time.time):
        self.space, self.table, self.seconds, self.clock = space, space.leases, seconds, clock
        self.db = dynamodb()

    def make_table(self) -> None:
        try:
            self.db.create_table(
                TableName=self.table,
                KeySchema=[{"AttributeName": "shard_id", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "shard_id", "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
        except self.db.exceptions.ResourceInUseException:
            return  # made already, by another reader
        while self.db.describe_table(TableName=self.table)["Table"]["TableStatus"] != "ACTIVE":
            time.sleep(0.1)

    def ensure(self, shard: str, parent: str = "") -> None:
        """A row for this shard, if there is none yet. Nobody owns it, and nothing of it is dealt with."""
        item = {"shard_id": {"S": shard}, "checkpoint": {"S": TRIM_HORIZON}, "counter": {"N": "0"}}
        if parent:
            item["parent"] = {"S": parent}
        try:
            self.db.put_item(TableName=self.table, Item=item, ConditionExpression="attribute_not_exists(shard_id)")
        except self.db.exceptions.ConditionalCheckFailedException:
            pass  # there is one already: keep its checkpoint

    def sync(self) -> None:
        """Make a row for every shard a reader may start on now.

        A shard with no parent, at once. A child of a split shard only once its parent is at
        SHARD_END: so a wallet's records in the parent are all dealt with before its records in
        the child. That keeps the order per wallet across a split.
        """
        self.make_table()
        known = {row["shard"]: row for row in self.rows()}
        for shard in shards(self.space):
            parent = shard.get("ParentShardId", "")
            if not parent or known.get(parent, {}).get("checkpoint") == SHARD_END:
                self.ensure(shard["ShardId"], parent)

    def rows(self) -> list[dict]:
        found, start = [], None
        while True:
            page = self.db.scan(TableName=self.table, ConsistentRead=True, **({"ExclusiveStartKey": start} if start else {}))
            found += [_row(item) for item in page["Items"]]
            start = page.get("LastEvaluatedKey")
            if not start:
                return sorted(found, key=lambda r: r["shard"])

    def get(self, shard: str) -> dict | None:
        item = self.db.get_item(TableName=self.table, Key={"shard_id": {"S": shard}}, ConsistentRead=True).get("Item")
        return _row(item) if item else None

    def _write(self, shard: str, update: str, condition: str, values: dict, names: dict | None = None) -> dict:
        try:
            answer = self.db.update_item(
                TableName=self.table,
                Key={"shard_id": {"S": shard}},
                UpdateExpression=update,
                ConditionExpression=condition,
                ExpressionAttributeNames={"#o": "owner", **(names or {})},
                ExpressionAttributeValues=values,
                ReturnValues="ALL_NEW",
            )
        except self.db.exceptions.ConditionalCheckFailedException as refused:
            raise LeaseLost(shard) from refused
        return _row(answer["Attributes"])

    def take(self, shard: str, owner: str) -> dict:
        """Take a lease that is free, mine, or expired. Returns the row, with its checkpoint. Raises LeaseLost."""
        now = self.clock()
        return self._write(
            shard,
            "SET #o = :me, expires_at = :until ADD #c :one",
            "attribute_exists(shard_id) AND (attribute_not_exists(#o) OR #o = :me OR expires_at < :now)",
            {":me": {"S": owner}, ":until": {"N": f"{now + self.seconds:.3f}"}, ":now": {"N": f"{now:.3f}"}, ":one": {"N": "1"}},
            {"#c": "counter"},
        )

    def steal(self, shard: str, owner: str, counter: int) -> dict:
        """Take a lease another reader holds, if nothing changed since we read its counter."""
        now = self.clock()
        return self._write(
            shard,
            "SET #o = :me, expires_at = :until, #c = :next",
            "#c = :seen",
            {":me": {"S": owner}, ":until": {"N": f"{now + self.seconds:.3f}"}, ":seen": {"N": str(counter)}, ":next": {"N": str(counter + 1)}},
            {"#c": "counter"},
        )

    def renew(self, shard: str, owner: str) -> dict:
        """Say "I still hold this" before it expires. Raises LeaseLost if another reader took it."""
        return self._write(
            shard,
            "SET expires_at = :until ADD #c :one",
            "#o = :me",
            {":me": {"S": owner}, ":until": {"N": f"{self.clock() + self.seconds:.3f}"}, ":one": {"N": "1"}},
            {"#c": "counter"},
        )

    def checkpoint(self, shard: str, owner: str, sequence: str) -> None:
        """Write how far this reader has got: the last sequence number dealt with. Only the owner may."""
        self._write(shard, "SET #k = :seq, expires_at = :until", "#o = :me", {":me": {"S": owner}, ":seq": {"S": sequence}, ":until": {"N": f"{self.clock() + self.seconds:.3f}"}}, {"#k": "checkpoint"})

    def release(self, shard: str, owner: str) -> None:
        """Give a lease back on a tidy stop, so the next reader need not wait for it to expire."""
        try:
            self._write(shard, "REMOVE #o", "#o = :me", {":me": {"S": owner}})
        except LeaseLost:
            pass  # somebody else has it already
