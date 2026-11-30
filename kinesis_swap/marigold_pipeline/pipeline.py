"""Play the fixed stream through Kinesis and milestone 3's readers, with or without a drill.

This is milestone 3's `play`, with Kafka swapped for Kinesis. The store, the compare script and
the drills are the same. A drill names moments of the stream. When the stream reaches such a
moment, `play` waits until the readers have caught up, and then stops a reader, starts one, or
lets a second one join. So a drill always happens between the same two messages, and every run
gives the same numbers.

Kinesis (the emulator), the lease table, the readers and Postgres are all real. Only the clock
is the stream's own.

    readers "team"    three readers, each with one shard of its own: a settled group.
    readers "group"   readers that share the shards through the lease table. A reader that
                      joins steals a lease from the busiest one.

One drill is new, and only Kinesis has it:

    split-a-shard     at 12:20 the busiest shard is split in two, while its reader still has
                      records to read in it. The parent is closed, two children take the new
                      records. The reader finishes the parent, then reads the children. Each
                      wallet's records must still be counted in the order they were sent.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass, field

from compare import tables
from compare.compare import compare
from drills import plan as drill_plan
from drills.plan import NO_DRILL, Drill
from generator import planted
from generator import play as stream
from marigold_pipeline import kinesis_tools
from marigold_pipeline.config import COMMIT_EVERY, SHARDS, STORE, Space, space
from marigold_pipeline.leases import Leases
from marigold_pipeline.reader import KinesisReader, ReaderCrashed, nothing
from marigold_pipeline.sender import Sender, send_fixed
from marigold_pipeline.store import below_zero

SPLIT_AT = planted.at(12, 20, 0)


def split_a_shard() -> Drill:
    return Drill("split-a-shard", "At 12:20 the busiest shard is split in two, while its reader still has records to read in it")


DRILLS = {**drill_plan.DRILLS, "split-a-shard": split_a_shard}


def get(name: str) -> Drill:
    return DRILLS[name]()


@dataclass
class Run:
    drill: Drill
    commit_every: int
    guarantee: str = "exactly-once"
    sent: int = 0
    counted: int = 0  # how many times a reader added a transaction to the store
    seen_again: int = 0  # messages a reader met again, and did not count: their id was already in the store
    set_aside: int = 0  # messages sent to the dead-letter stream
    replayed: int = 0  # fixed messages put back by hand
    crashes: int = 0
    starts: int = 0
    below_zero: dict = field(default_factory=dict)  # wallets the store saw below zero
    shard_of: dict = field(default_factory=dict)  # transaction_id -> shard
    per_shard: dict = field(default_factory=dict)  # shard -> records put in it
    sequence_of: dict = field(default_factory=dict)  # transaction_id -> sequence number
    moved: list[str] = field(default_factory=list)  # shards that went to the reader that joined
    split: dict = field(default_factory=dict)  # the shard that was split, and its two children
    leases: list = field(default_factory=list)  # the lease table at the end, before the readers stop
    order_breaks: int = 0  # times a wallet's transaction was counted before one it sent earlier
    # Exact, from the run itself: it knows every message it sent, and every time one was counted.
    never_counted: int = 0
    counted_again: int = 0
    result: dict = field(default_factory=dict)  # what the compare script says at the end

    def describe(self) -> str:
        return f"sender -> Kinesis, {SHARDS} shards, the wallet is the partition key -> readers, {self.guarantee} -> Postgres. Checkpoint every {self.commit_every}"


def order_breaks(counted_order: list[str], sent_order: dict[str, int], wallet_of: dict[str, str]) -> int:
    """How often a wallet's transaction was counted after one that was sent later. 0 means order was kept."""
    last: dict[str, int] = {}
    breaks = 0
    for transaction_id in counted_order:
        wallet, at = wallet_of[transaction_id], sent_order[transaction_id]
        if at < last.get(wallet, -1):
            breaks += 1
        last[wallet] = max(at, last.get(wallet, -1))
    return breaks


def play(
    drill: Drill | str | None = None,
    where: Space | str | None = None,
    guarantee: str = "exactly-once",
    commit_every: int = COMMIT_EVERY,
    extras: tuple[str, ...] = ("resend",),
    watch: Callable = nothing,
    replay_fixed: bool = False,
    fmt: str = "json",
    parent_first: bool = True,
) -> Run:
    """Play the stream once, from nothing, and hold the dashboard against the answer key."""
    drill = get(drill) if isinstance(drill, str) else (drill or NO_DRILL)
    where = where if isinstance(where, Space) else space(where)
    kinesis_tools.reset(where)
    run = Run(drill, commit_every, guarantee)
    crashed_on: set[str] = set()
    times: dict[str, int] = {}  # transaction_id -> how many times it was counted
    counted_order: list[str] = []

    def see(what: str, **details) -> None:
        if what == "counted":
            run.counted += 1
            transaction_id = details["event"]["transaction_id"]
            times[transaction_id] = times.get(transaction_id, 0) + 1
            counted_order.append(transaction_id)
        elif what == "seen again":
            run.seen_again += 1
        elif what == "set aside":
            run.set_aside += 1
        watch(what, **details)

    def between(event: dict) -> None:
        if event["transaction_id"] in drill.crash_on and event["transaction_id"] not in crashed_on:
            crashed_on.add(event["transaction_id"])  # an accident happens once
            raise ReaderCrashed(event["transaction_id"])

    first_shards = [s["ShardId"] for s in kinesis_tools.shards(where)]

    def start(name: str, shards: tuple[str, ...] | None) -> KinesisReader:
        run.starts += 1
        return KinesisReader(where, name, shards, commit_every, between, see, guarantee=guarantee, parent_first=parent_first)

    messages = stream.stream(extras + (("broken",) if drill.broken_message else ()))
    sender = Sender(where, fmt)
    grouped = drill.reader_joins_at is not None
    # team[n] is the reader of shard n. None means it is down.
    team: dict = {0: start("reader-a", None)} if grouped else {n: start(f"reader-{n + 1}", (first_shards[n],)) for n in range(SHARDS)}

    def catch_up() -> None:
        """Let every running reader count everything that is in the stream now."""
        sender.flush()
        for slot in list(team):
            while team[slot] is not None:
                try:
                    team[slot].read_new()
                    break
                except ReaderCrashed as crash:
                    run.crashes += 1
                    see("crashed", reader=team[slot].name, why=str(crash))
                    team[slot].close(commit=False)  # a crash does not get to checkpoint
                    team[slot] = start(team[slot].name, None if grouped else (first_shards[slot],))

    def stop(slots: list[int]) -> None:
        for slot in slots:
            if team[slot] is not None:
                team[slot].close(commit=True)  # a tidy stop: it checkpoints first
                team[slot] = None

    def restart(slots: list[int]) -> None:
        for slot in slots:
            if team[slot] is None:
                team[slot] = start(f"reader-{slot + 1}", (first_shards[slot],))

    def join() -> None:
        """A second reader joins. It steals one lease from the first, which finds out at its next renewal."""
        team[1] = start("reader-b", None)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            for reader in team.values():
                reader.read_new()
            if team[1].shards() and len(team[0].shards()) + len(team[1].shards()) == SHARDS:
                run.moved = team[1].shards()
                see("joined", reader="reader-b", shards=run.moved)
                return
        raise TimeoutError("The readers did not share the shards within a minute.")

    def split() -> None:
        """Split the shard with the most records so far, in the middle of its range of hash keys.

        No catch-up first: its reader still has records to read in the parent when it closes.
        """
        sender.flush()
        busiest = max(first_shards, key=lambda s: sum(1 for v in sender.shard_of.values() if v == s))
        shard = next(s for s in kinesis_tools.shards(where) if s["ShardId"] == busiest)
        low, high = int(shard["HashKeyRange"]["StartingHashKey"]), int(shard["HashKeyRange"]["EndingHashKey"])
        kinesis_tools.kinesis().split_shard(StreamName=where.stream, ShardToSplit=busiest, NewStartingHashKey=str((low + high) // 2 + 1))
        kinesis_tools.wait_active(where.stream)
        unread = sum(1 for v in sender.shard_of.values() if v == busiest)
        children = [s["ShardId"] for s in kinesis_tools.shards(where) if s.get("ParentShardId") == busiest]
        run.split = {"parent": busiest, "children": children, "records_in_parent": unread}
        see("split", shard=busiest, children=children)

    # What the drill does, and when. Each entry: the moment, whether to catch up first, and the action.
    steps: list[tuple] = []
    if drill.reader_down:
        everyone = list(range(SHARDS))
        steps += [(drill.reader_down[0], True, lambda: stop(everyone)), (drill.reader_down[1], True, lambda: restart(everyone))]
    if drill.one_reader_down:
        # The shard of a key is known before it is sent: the MD5 of the wallet, in a shard's range.
        wallet = next(m.wallet_id for m in messages if m.transaction_id == drill.its_partition_has)
        hit = [first_shards.index(kinesis_tools.shard_for(where, wallet))]
        steps += [(drill.one_reader_down[0], True, lambda: stop(hit)), (drill.one_reader_down[1], True, lambda: restart(hit))]
    if grouped:
        steps.append((drill.reader_joins_at, True, join))
    if drill.name == "split-a-shard":
        steps.append((SPLIT_AT, False, split))
    steps.sort(key=lambda step: step[0])

    for message in messages:
        while steps and message.sent_time >= steps[0][0]:
            _, first, action = steps.pop(0)
            if first:
                catch_up()
            action()
        sender.send(message)
        run.sent += 1
        see("sent", message=message)

    catch_up()
    for _, _, action in steps:  # anything the drill had still planned
        action()
    catch_up()
    if replay_fixed and run.set_aside:
        send_fixed(where, stream.broken().line())  # a person read the dead-letter stream, and sends the payment again
        run.replayed += 1
        catch_up()
    for reader in team.values():
        if reader is not None:
            reader.commit()
    run.leases = lease_rows(where)
    for reader in team.values():
        if reader is not None:
            reader.close(commit=True)
    run.shard_of, run.sequence_of, run.per_shard = dict(sender.shard_of), dict(sender.sequence_of), dict(sender.per_shard)
    expected = dict.fromkeys((m.transaction_id for m in messages), 1)  # a payment the app sends twice is one payment
    run.never_counted = sum(max(0, n - times.get(i, 0)) for i, n in expected.items())
    run.counted_again = sum(max(0, times.get(i, 0) - n) for i, n in expected.items())
    sent_order: dict[str, int] = {}
    for n, m in enumerate(messages):
        sent_order.setdefault(m.transaction_id, n)
    run.order_breaks = order_breaks(counted_order, sent_order, {m.transaction_id: m.wallet_id for m in messages})
    run.below_zero = below_zero(STORE, where.schema)
    run.result = compare(tables.read_postgres(STORE, where.schema))
    return run


def lease_rows(where: Space) -> list[dict]:
    """The lease table as it is now: shard, owner, checkpoint."""
    return [{"shard": r["shard"], "owner": r["owner"], "checkpoint": r["checkpoint"]} for r in Leases(where).rows()]
