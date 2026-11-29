"""Play the fixed stream through the Flink job, and hold the dashboard against the answer key.

Flink handles one event at a time, as it arrives, on the computer's clock. So `play` sends the
stream at SPEED times real speed: ninety minutes in about three. The job's rules
that count in seconds (a quiet partition, a payment waiting for its top-up) are scaled by the
same speed, so the stream sees the same rules it would see at real speed.

    drill "stop-with-a-savepoint"   at 12:20 the job is stopped with a savepoint, and a new job is
                                    started from it, as for a new version of the code
    drill "kill-the-taskmanager"    at 12:20 the TaskManager's container is killed and started again;
                                    Flink restarts the job from its last checkpoint
    drill "a-quiet-partition"       partition 0 gets nothing from 12:40 to 12:50, then all of it at once
    drill "a-payment-before-its-top-up"
                                    W090's top-up and payment are sent the other way round
    drill "a-broken-message"        one message is cut off in the middle: it has no schema at all
"""

import time
from dataclasses import dataclass, field

from compare import tables
from compare.compare import compare
from generator import planted
from generator import play as stream
from marigold_pipeline import flink, kafka_tools, objectstore
from marigold_pipeline.config import HOLD_SECONDS, IDLE_MINUTES, PARTITIONS, STORE, Space, space
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import below_zero, closed_minutes, counted, make_tables, recorded

SPEED = 30
DRILLS = {
    "none": "A quiet day: nothing is stopped",
    "stop-with-a-savepoint": "At 12:20 the job is stopped with a savepoint, and started again from it",
    "kill-the-taskmanager": "At 12:20 the TaskManager is killed; Flink restarts the job from its last checkpoint",
    "a-quiet-partition": "Partition 0 gets nothing from 12:40 to 12:50, then all of it at once",
    "a-payment-before-its-top-up": "W090's payment is sent before the top-up that pays for it",
    "a-broken-message": "One message, sent at 12:27:07, is cut off in the middle",
}
SAME_AS = {
    "stop-the-reader": "stop-with-a-savepoint",
    "stop-the-job": "stop-with-a-savepoint",
    "crash-the-reader": "kill-the-taskmanager",
}


def drill_name(drill) -> str:
    name = getattr(drill, "name", drill) or "none"
    return SAME_AS.get(name, name)


@dataclass
class Run:
    drill: str
    trust_clock: bool
    hold: bool
    sent: int = 0
    seconds: float = 0.0
    savepoint: str = ""
    restarts: int = 0
    checkpoints: dict = field(default_factory=dict)
    held: list = field(default_factory=list)  # the quiet partition's messages, sent at 12:50
    closed_while_quiet: int | None = None  # minutes closed while partition 0 was quiet
    late: list = field(default_factory=list)
    corrected: list = field(default_factory=list)
    set_aside: int = 0
    below_zero: dict = field(default_factory=dict)
    partition_of: dict = field(default_factory=dict)
    result: dict = field(default_factory=dict)


def _swapped(messages: list) -> list:
    """W090's top-up at 12:12:03 and its payment 1.2 seconds later, sent the other way round.

    The pair is the first top-up of W090 at or after ONE_READER_DOWN_FROM, the moment milestone 2
    planted it, and the payment that follows it.
    """
    wallet = [i for i, m in enumerate(messages) if m.wallet_id == planted.QUICK_PAIR]
    first = next(
        i
        for i in wallet
        if messages[i].kind == "top_up" and messages[i].sent_time >= planted.ONE_READER_DOWN_FROM
    )
    second = wallet[wallet.index(first) + 1]
    messages = list(messages)
    messages[first], messages[second] = messages[second], messages[first]
    return messages


def _settle(where: Space, expected: int, seconds: float = 90) -> None:
    """Wait until the store has counted `expected` transactions, or nothing has changed for a while."""
    deadline, last, still = time.monotonic() + seconds, -1, time.monotonic()
    while time.monotonic() < deadline:
        now = counted(STORE, where.schema)
        if now >= expected:
            return
        if now != last:
            last, still = now, time.monotonic()
        elif time.monotonic() - still > 15:
            return
        time.sleep(0.3)


def play(
    where: Space | str | None = None,
    drill="none",
    trust_clock: bool = False,
    hold: bool = True,
    speed: float = SPEED,
    idle: bool = True,
    say=lambda *a: None,
) -> Run:
    """One run of the whole stream through the Flink job."""
    where = where if isinstance(where, Space) else space(where)
    drill = drill_name(drill)
    if drill not in DRILLS:
        raise ValueError(f"No drill {drill!r} in milestone 6. There are: {', '.join(DRILLS)}")
    flink.cancel_all(f"marigold {where.name}")
    kafka_tools.reset(where)
    objectstore.forget(where)
    make_tables(STORE, where.schema, empty=True)
    run = Run(drill, trust_clock, hold)
    options = [] + (["--trust-clock"] if trust_clock else []) + ([] if hold else ["--no-hold"])
    options += ["--idle-seconds", f"{IDLE_MINUTES * 60 / speed if idle else 0:.3f}"]
    options += [
        "--hold-seconds",
        f"{HOLD_SECONDS / speed:.3f}",
    ]  # the hold, in the stream's own time, as the idle rule
    job = flink.start(where, *options)
    say(f"job {job} running")

    extras = ("resend", "broken") if drill == "a-broken-message" else ("resend",)
    messages = stream.stream(extras)
    if drill == "a-payment-before-its-top-up":
        messages = _swapped(messages)
    sender = Sender(where, version=2)
    began, first = time.monotonic(), messages[0].sent_time
    stopped_at = planted.READER_DOWN_FROM
    for message in messages:
        due = (message.sent_time - first).total_seconds() / speed
        if due > time.monotonic() - began:
            time.sleep(due - (time.monotonic() - began))
        if (
            drill in ("stop-with-a-savepoint", "kill-the-taskmanager")
            and stopped_at
            and message.sent_time >= stopped_at
        ):
            stopped_at = None
            sender.flush()
            if drill == "stop-with-a-savepoint":
                run.savepoint = flink.stop_with_savepoint(job, where)
                say(f"12:20 stopped with a savepoint: {run.savepoint}")
                job = flink.start(where, *options, savepoint=run.savepoint)
            else:
                _kill_the_taskmanager(job)
                say("12:20 the TaskManager was killed, and started again")
            began = (
                time.monotonic() - due
            )  # the stream paused while the job stopped: carry on from this message
        if drill == "a-quiet-partition":
            if planted.QUIET_FROM <= message.sent_time < planted.QUIET_UNTIL:
                # the partition the wallet's key hashes to: known before the message is sent,
                # so a wallet that first sends inside the quiet ten minutes is held back too
                if (
                    kafka_tools.partition_for(message.wallet_id, PARTITIONS)
                    == planted.QUIET_PARTITION
                ):
                    run.held.append(message)
                    continue
            elif (
                run.held
                and message.sent_time >= planted.QUIET_UNTIL
                and run.closed_while_quiet is None
            ):
                time.sleep(2)
                quiet_minutes = {
                    m
                    for m in closed_minutes(STORE, where.schema)
                    if planted.QUIET_FROM.strftime("%Y-%m-%dT%H:%M") <= m
                }
                run.closed_while_quiet = len(quiet_minutes)
                for held in run.held:  # partition 0 wakes up: ten minutes of its messages at once
                    sender.send(held)
                    run.sent += 1
        sender.send(message)
        run.sent += 1
    sender.flush()
    run.seconds = round(time.monotonic() - began, 1)
    time.sleep(
        HOLD_SECONDS / speed + 1
    )  # a payment still waiting for a top-up is counted when its timer fires
    _settle(where, 1561)
    run.checkpoints = flink.checkpoints(job)
    run.restarts = flink.restarts(job)
    flink.cancel(job)
    run.partition_of = dict(sender.partition_of)
    run.late = recorded(STORE, where.schema, "late_events")
    run.corrected = recorded(STORE, where.schema, "corrected_clocks")
    run.set_aside = len(kafka_tools.dead_letters(where))
    run.below_zero = below_zero(STORE, where.schema)
    run.result = compare(tables.read_postgres(STORE, where.schema))
    return run


def _kill_the_taskmanager(job: str) -> None:
    import subprocess

    subprocess.run(["docker", "kill", "marigold-flink-tm"], capture_output=True, timeout=60)
    subprocess.run(["docker", "start", "marigold-flink-tm"], capture_output=True, timeout=60)
    time.sleep(3)
    flink.wait_running(job, seconds=240)
