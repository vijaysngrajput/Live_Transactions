"""The two scripts as real, long-running programs, on your computer's clock.

Start a reader in one terminal, the sender in another:

    uv run python -m marigold_pipeline read --name reader-1
    uv run python -m marigold_pipeline send --speed 60

Start `read` in a second and a third terminal, with other names, and watch them share the three
shards through the lease table. Stop one with Ctrl+C: it gives its leases back, and the others
take them. Kill one hard, and the others take its leases when they expire, ten seconds later.
"""

import signal
import time
from datetime import datetime

from generator import play as stream
from generator.play import Sent
from marigold_pipeline.config import COMMIT_EVERY, Space
from marigold_pipeline.reader import KinesisReader
from marigold_pipeline.sender import Sender


def send(where: Space, speed: float = 60.0, start: datetime | None = None, end: datetime | None = None, quiet: bool = False) -> dict:
    """The sender. It plays the stream at `speed`. Records wait at most a tenth of a second for their call."""
    sender = Sender(where, linger=0.1)
    began = time.monotonic()
    for t in stream.at_speed(speed, start, end):
        sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
    sender.flush()
    took = time.monotonic() - began
    if not quiet:
        print(f"sender: {sender.sent} messages sent to {where.stream} in {took:.1f} seconds, in {sender.calls} calls.")
    return {"sent": sender.sent, "seconds": took, "calls": sender.calls}


def read(
    where: Space,
    name: str = "reader-1",
    commit_every: int = COMMIT_EVERY,
    stop_when_idle: float | None = None,
    guarantee: str = "exactly-once",
) -> int:
    """A reader in the group. It runs until Ctrl+C, or until it has been idle for a while."""
    counted = 0

    def watch(what: str, **details) -> None:
        nonlocal counted
        if what == "counted":
            counted += 1
        elif what in ("took", "stole", "lost", "shard ended"):
            print(f"{name}: {what} {details.get('shard')}", flush=True)

    reader = KinesisReader(where, name, None, commit_every, watch=watch, guarantee=guarantee)
    stopping = []
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(True))
    print(f"{name}: reading {where.stream}, leases in {where.leases}. Stop with Ctrl+C.", flush=True)
    idle_since, last = time.monotonic(), 0
    try:
        while not stopping:
            reader.read_new()
            if counted != last:
                idle_since, last = time.monotonic(), counted
            elif stop_when_idle is not None and time.monotonic() - idle_since >= stop_when_idle:
                break
            time.sleep(0.2)  # caught up: ask again soon
    except KeyboardInterrupt:
        pass
    reader.close(commit=True)  # a tidy stop: checkpoint what was counted, give the leases back
    print(f"{name}: stopped tidily after {counted} transactions, {reader.retries} retries of the store.", flush=True)
    return 0
