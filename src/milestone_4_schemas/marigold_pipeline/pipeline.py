"""Play the fixed stream through Kafka and this milestone's readers, with or without a drill.

From milestone 3: `guarantee` runs the readers three ways on the same drill, a message that can
never be counted is set aside, and `replay_fixed` puts fixed messages back at the end, as a person would.

New in milestone 4: `releases` plays the app team's two releases. At 12:30 the app ships a new
field, version 2, and the registry accepts it. At 12:35 it tries to rename `amount`, version 3,
and the registry refuses it: the release is stopped, and the app goes on in version 2. With
`cents`, the second release instead keeps the field and sends cents in it. The schema cannot see
that. The data contract can.

`play` sends the messages in the order the phones sent them. A drill names moments of the
stream. When the stream reaches such a moment, `play` waits until the readers have caught
up, and then stops a reader, starts one, or lets a second one join. So a drill always
happens between the same two messages, and every run gives the same numbers.

Kafka, the readers and Postgres are all real. Only the clock is the stream's own.

    readers "team"    three readers, each with one partition of its own. This is how a
                      consumer group shares the work when it is settled.
    readers "group"   real readers that join a real consumer group. Kafka hands out the
                      partitions, and takes them back when a reader joins. Slower to start.
"""

import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from compare import tables
from compare.compare import compare
from drills.plan import NO_DRILL, Drill
from generator import planted
from generator import play as stream
from marigold_pipeline import kafka_tools
from marigold_pipeline.config import COMMIT_EVERY, PARTITIONS, STORE, Space, space
from marigold_pipeline.reader import Decoder, KafkaReader, ReaderCrashed, nothing
from marigold_pipeline.replay import fix_cents, send_fixed
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import below_zero, make_tables


@dataclass
class Run:
    keyed: bool
    drill: Drill
    commit_every: int
    guarantee: str = "exactly-once"
    sent: int = 0
    counted: int = 0  # how many times a reader added a transaction to the store
    seen_again: int = 0  # messages a reader met again, and did not count: their id was already in the store
    set_aside: int = 0  # messages sent to the dead-letter queue
    replayed: int = 0  # fixed messages put back by hand
    refused: list = field(default_factory=list)  # versions the registry refused
    reasons: dict = field(default_factory=dict)  # why messages were set aside: reason -> how many
    crashes: int = 0
    starts: int = 0
    below_zero: dict = field(default_factory=dict)  # wallets the store saw below zero
    partition_of: dict = field(default_factory=dict)  # transaction_id -> partition
    moved: list[int] = field(default_factory=list)  # partitions that went to the reader that joined
    # Exact, from the run itself: it knows every message it sent, and every time one was counted.
    never_counted: int = 0  # messages that were sent and never counted
    counted_again: int = 0  # times a message was counted that had been counted before
    result: dict = field(default_factory=dict)  # what the compare script says at the end

    def describe(self) -> str:
        key = "the wallet is the key" if self.keyed else "no key"
        return f"sender -> Kafka, {PARTITIONS} partitions, {key} -> readers, {self.guarantee} -> Postgres. Commit every {self.commit_every}"


def play(
    keyed: bool = True,
    drill: Drill = NO_DRILL,
    commit_every: int = COMMIT_EVERY,
    extras: tuple[str, ...] = ("resend",),
    where: Space | str | None = None,
    watch: Callable = nothing,
    guarantee: str = "exactly-once",
    replay_fixed: bool = False,
    releases: bool = False,
    cents: bool = False,
    reader_version: int | None = None,
) -> Run:
    """Play the stream once, from nothing, and hold the dashboard against the answer key."""
    where = where if isinstance(where, Space) else space(where)
    kafka_tools.reset(where)
    make_tables(STORE, where.schema, empty=True)
    run = Run(keyed, drill, commit_every, guarantee)
    crashed_on: set[str] = set()
    aside: list[dict] = []
    times: dict[str, int] = {}  # transaction_id -> how many times it was counted

    def see(what: str, **details) -> None:
        if what == "counted":
            run.counted += 1
            transaction_id = details["event"]["transaction_id"]
            times[transaction_id] = times.get(transaction_id, 0) + 1
        elif what == "seen again":
            run.seen_again += 1
        elif what == "set aside":
            run.set_aside += 1
            run.reasons[details["reason"]] = run.reasons.get(details["reason"], 0) + 1
            aside.append(details)
        watch(what, **details)

    def between(event: dict) -> None:
        if event["transaction_id"] in drill.crash_on and event["transaction_id"] not in crashed_on:
            crashed_on.add(event["transaction_id"])  # an accident happens once
            raise ReaderCrashed(event["transaction_id"])

    def start(name: str, partitions: tuple[int, ...] | None) -> KafkaReader:
        run.starts += 1
        return KafkaReader(where, name, partitions, commit_every, between, see, guarantee=guarantee, reader_version=reader_version)

    base = extras + (("broken",) if drill.broken_message else ()) + (("new_field",) if releases else ())
    if releases and cents:
        base += ("cents",)
    shipped = stream.stream(base)  # what the app sends if no release is refused
    planned = stream.stream(base + ("renamed",)) if releases and not cents else shipped  # the rename the app wants to ship
    messages = shipped
    sender = Sender(where, keyed)
    grouped = drill.reader_joins_at is not None
    # team[p] is the reader of partition p. None means it is down.
    team: dict = {0: start("reader-a", None)} if grouped else {p: start(f"reader-{p + 1}", (p,)) for p in range(PARTITIONS)}

    def catch_up() -> None:
        """Let every running reader count everything that is in Kafka now."""
        sender.flush()
        for slot in list(team):
            while team[slot] is not None:
                try:
                    team[slot].read_new()
                    break
                except ReaderCrashed as crash:
                    run.crashes += 1
                    see("crashed", reader=team[slot].name, why=str(crash))
                    team[slot].close(commit=False)  # a crash does not get to commit
                    team[slot] = start(f"reader-{slot + 1}" if not grouped else ("reader-a", "reader-b")[slot], None if grouped else (slot,))

    def stop(slots: list[int]) -> None:
        for slot in slots:
            if team[slot] is not None:
                team[slot].close(commit=True)  # a tidy stop: it commits first
                team[slot] = None

    def restart(slots: list[int]) -> None:
        for slot in slots:
            if team[slot] is None:
                team[slot] = start(f"reader-{slot + 1}", (slot,))

    def join() -> None:
        """A second reader joins the group. Kafka takes every partition back, and hands them out again."""
        team[1] = start("reader-b", None)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            for reader in team.values():  # both must keep asking, or Kafka thinks they are gone
                for record in reader.consumer.consume(num_messages=50, timeout=0.2):
                    if not record.error():
                        reader._one(record)
            if team[1].assignment() and len(team[0].assignment()) + len(team[1].assignment()) == PARTITIONS:
                run.moved = team[1].assignment()
                see("joined", reader="reader-b", partitions=run.moved)
                return
        raise TimeoutError("The group did not settle within a minute.")

    # What the drill does, and when. Each entry: the moment, and the action.
    plan: list[tuple] = []
    if drill.reader_down:
        everyone = list(range(PARTITIONS))
        plan += [(drill.reader_down[0], lambda: stop(everyone)), (drill.reader_down[1], lambda: restart(everyone))]
    if drill.one_reader_down:
        def which() -> list[int]:
            sender.flush()
            return [sender.partition_of[drill.its_partition_has]]

        hit: list[int] = []
        plan += [
            (drill.one_reader_down[0], lambda: (hit.extend(which_later()), stop(hit))),
            (drill.one_reader_down[1], lambda: restart(hit)),
        ]
    if grouped:
        plan.append((drill.reader_joins_at, join))
    renamed = [False]
    if releases:
        plan.append((planted.NEW_FIELD_FROM, lambda: sender.release(2)))

        def second_release() -> None:
            if not cents:  # the rename needs a new version; the registry decides
                renamed[0] = sender.release(3)
            run.refused = list(sender.refused)

        plan.append((planted.IN_CENTS_FROM, second_release))
    plan.sort(key=lambda step: step[0])

    # The partition of a message is only known once Kafka has it. So for "stop one reader" we look
    # ahead: we ask where the named transaction will go, by the same rule the sender uses.
    def which_later() -> list[int]:
        target = next(m for m in messages if m.transaction_id == drill.its_partition_has)
        if not keyed:
            return [messages.index(target) % PARTITIONS]
        probe = Sender(Space(where.name + "_probe"), keyed=True)
        kafka_tools.reset(Space(where.name + "_probe"))
        probe.send(target)
        probe.flush()
        found = probe.partition_of[target.transaction_id]
        kafka_tools.delete_topic(Space(where.name + "_probe").topic)
        return [found]

    for n, message in enumerate(messages):
        while plan and message.sent_time >= plan[0][0]:
            catch_up()
            plan.pop(0)[1]()
        sender.send(planned[n] if renamed[0] else message)
        run.sent += 1
        see("sent", message=message)

    catch_up()
    for _, action in plan:  # anything the drill had still planned
        action()
    catch_up()
    if replay_fixed and run.set_aside:
        # A person read the dead-letter queue, found what went wrong, and sends the payments again, fixed.
        decoder, fixed = Decoder(where), []
        for entry in aside:
            if entry["reason"] == "no known schema":
                fixed.append(json.loads(stream.broken().line()))  # the phone sends the whole payment again
            elif entry["reason"].startswith("contract: amount"):
                event, _, _ = decoder.check(entry["value"])
                fixed.append(fix_cents(event))
        if fixed:
            send_fixed(where, json.dumps(fixed))
            run.replayed += len(fixed)
            catch_up()
    for reader in team.values():
        if reader is not None:
            reader.close(commit=True)
    run.partition_of = dict(sender.partition_of)
    expected = dict.fromkeys((m.transaction_id for m in messages), 1)  # a payment the app sends twice is one payment
    run.never_counted = sum(max(0, n - times.get(i, 0)) for i, n in expected.items())
    run.counted_again = sum(max(0, times.get(i, 0) - n) for i, n in expected.items())
    run.below_zero = below_zero(STORE, where.schema)
    run.result = compare(tables.read_postgres(STORE, where.schema))
    return run
