"""Play the fixed stream through the Spark job, and hold the dashboard against the answer key.

Spark works in micro-batches, and its watermark moves after each batch. So the order in which
data reaches it matters, as it does on a real day. `play` sends the stream five minutes of the
stream's clock at a time, and after each five minutes lets the job catch up. Every run gives the
same numbers.

    drill "stop-the-job"       the job is stopped at 12:20, and started again: it carries on from
                               its checkpoint, with its state
    drill "crash-a-write"      a batch's write to Postgres fails half way; the job is started again
                               and writes the batch again
    drill "a-broken-message"   one message is cut off in the middle: it has no schema at all
    drill "a-quiet-partition"  partition 0 gets nothing from 12:40 to 12:50, then all of it at once
"""

from dataclasses import dataclass, field

from compare import tables
from compare.compare import compare
from generator import planted
from generator import play as stream
from marigold_pipeline import kafka_tools, objectstore
from marigold_pipeline.config import STORE, Space, space
from marigold_pipeline.job import Job
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import make_tables, write_minutes

DRILLS = {
    "none": "A quiet day: nothing is stopped",
    "stop-the-job": "The job is stopped at 12:20, and started again from its checkpoint",
    "crash-a-write": "One batch's write to the store fails half way, and the job starts again",
    "a-broken-message": "One message, sent at 12:27:07, is cut off in the middle",
    "a-quiet-partition": "Partition 0 gets nothing from 12:40 to 12:50, then all of it at once",
}
# The drills of milestones 1 to 4 that mean the same here.
SAME_AS = {"stop-the-reader": "stop-the-job", "crash-the-reader": "crash-a-write"}
CHUNK_MINUTES = 5


def drill_name(drill) -> str:
    name = getattr(drill, "name", drill) or "none"
    return SAME_AS.get(name, name)


class WriteCrashed(Exception):
    """A drill makes one batch's write to the store fail half way."""


@dataclass
class Run:
    guard_clock: bool
    drill: str
    sent: int = 0
    batches: int = 0
    restarts: int = 0
    set_aside: dict = field(default_factory=dict)
    # (the stream's five minutes, the job's watermark after them)
    watermarks: list = field(default_factory=list)
    # the quiet partition: the messages held back, and the ids among them never counted
    held: list = field(default_factory=list)
    # where every message went: transaction_id -> partition, and -> (partition, offset)
    partition_of: dict = field(default_factory=dict)
    offset_of: dict = field(default_factory=dict)
    result: dict = field(default_factory=dict)

    def keep_set_aside(self, job: Job) -> None:
        for reason, count in job.set_aside.items():
            self.set_aside[reason] = self.set_aside.get(reason, 0) + count
        job.set_aside = {}


def _chunk(moment) -> str:
    return f"{moment.hour:02d}:{moment.minute // CHUNK_MINUTES * CHUNK_MINUTES:02d}"


def play(
    where: Space | str | None = None,
    guard_clock: bool = True,
    drill="none",
    extras: tuple[str, ...] = ("resend",),
    say=lambda *a: None,
) -> Run:
    """One run of the whole stream through the Spark job. `guard_clock=False` switches the clock rule off."""
    where = where if isinstance(where, Space) else space(where)
    drill = drill_name(drill)
    if drill not in DRILLS:
        raise ValueError(f"No drill {drill!r} in milestone 5. There are: {', '.join(DRILLS)}")
    if drill == "a-broken-message":
        extras = (*extras, "broken")
    kafka_tools.reset(where)
    objectstore.forget(where)
    make_tables(STORE, where.schema, empty=True)
    run = Run(guard_clock, drill)
    messages = stream.stream(extras)
    crashed: list[int] = []

    def on_batch(query: str, batch_id: int, rows: list) -> None:
        if query != "minutes":
            return
        run.batches += 1
        late_in_the_day = run.sent > len(messages) // 2
        if drill == "crash-a-write" and not crashed and len(rows) > 4 and late_in_the_day:
            crashed.append(batch_id)
            half = rows[: len(rows) // 2]
            write_minutes(STORE, where.schema, half)  # half the batch is written...
            raise WriteCrashed(f"batch {batch_id}")  # ...and the job stops

    def start() -> Job:
        return Job(where, guard_clock, trigger="0 seconds", on_batch=on_batch).start()

    sender = Sender(where, version=2)
    wallet_of: dict[str, str] = {}
    quiet_wallets: set[str] | None = None
    job = start()
    minute = None
    for message in messages:
        now = _chunk(message.sent_time)
        if now != minute and minute is not None:
            sender.flush()
            job = _catch_up(job, start, run)
            run.watermarks.append((minute, job.watermark()))
            say(f"{minute}: {run.sent} sent, watermark {job.watermark()}")
            if drill == "a-quiet-partition" and now == _chunk(planted.QUIET_UNTIL):
                # Partition 0 wakes up: ten minutes of its messages at once, after the others moved the watermark on.
                for held in run.held:
                    sender.send(held)
                sender.flush()
                job = _catch_up(job, start, run)
                say(
                    f"{minute}: the {len(run.held)} held messages of partition 0 arrive, watermark {job.watermark()}"
                )
            if drill == "stop-the-job" and now == _chunk(planted.READER_DOWN_FROM):
                # All of 12:15 to 12:20 is counted: a tidy stop, as for a new version of the job.
                run.keep_set_aside(job)
                job.stop()
                run.restarts += 1
                job = start()
        minute = now
        if (
            drill == "a-quiet-partition"
            and planted.QUIET_FROM <= message.sent_time < planted.QUIET_UNTIL
        ):
            if quiet_wallets is None:  # the wallets whose messages go to the quiet partition
                quiet_wallets = {
                    wallet_of[t]
                    for t, p in sender.partition_of.items()
                    if p == planted.QUIET_PARTITION
                }
            if message.wallet_id in quiet_wallets:
                run.held.append(message)
                run.sent += 1
                continue
        wallet_of[message.transaction_id] = message.wallet_id
        sender.send(message)
        run.sent += 1
    sender.flush()
    job = _catch_up(job, start, run)
    run.watermarks.append((minute, job.watermark()))
    run.keep_set_aside(job)
    job.stop()
    run.partition_of, run.offset_of = dict(sender.partition_of), dict(sender.offset_of)
    run.result = compare(tables.read_postgres(STORE, where.schema))
    return run


def _catch_up(job: Job, start, run: Run) -> Job:
    """Let the job process everything sent so far. If a write crashed, start the job again from its checkpoint."""
    while True:
        try:
            job.catch_up()
            return job
        except Exception as error:
            if "WriteCrashed" not in str(error) and not isinstance(error, WriteCrashed):
                raise
            run.keep_set_aside(job)
            job.stop()
            run.restarts += 1
            job = start()
