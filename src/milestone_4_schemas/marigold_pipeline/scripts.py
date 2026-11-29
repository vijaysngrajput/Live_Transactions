"""The two scripts as real, long-running programs, on your computer's clock.

Start a reader in one terminal, the sender in another:

    uv run python -m marigold_pipeline read --name reader-1
    uv run python -m marigold_pipeline send --speed 60

Start `read` in a second and a third terminal, with other names, and watch Kafka share the
three partitions between them. Stop one with Ctrl+C, and watch the others take its partition.
"""

import os
import signal
import time
from datetime import datetime

from generator import play as stream
from generator.play import Sent
from marigold_pipeline.config import COMMIT_EVERY, Space
from marigold_pipeline.reader import KafkaReader
from marigold_pipeline.sender import Sender

CRASH_EXIT_CODE = 86


def send(
    where: Space,
    speed: float = 60.0,
    start: datetime | None = None,
    end: datetime | None = None,
    rate: float | None = None,
    seconds: float = 5.0,
    keyed: bool = True,
    settings: dict | None = None,
    quiet: bool = False,
) -> dict:
    """The sender. It plays the stream at `speed`, or sends load at `rate` messages per second."""
    sender = Sender(where, keyed, settings=settings)
    began = time.monotonic()
    if rate:
        wallets = [t.wallet_id for t in stream.messages()]
        for n, line in enumerate(stream.at_rate(rate, seconds)):
            sender.send(Sent(datetime.now(), wallets[n % len(wallets)], f"load-{n}", line, "payment"))
    else:
        for t in stream.at_speed(speed, start, end):
            sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
    sender.flush()
    took = time.monotonic() - began
    if not quiet:
        print(f"sender: {sender.sent} messages sent to {where.topic} in {took:.1f} seconds.")
    return {"sent": sender.sent, "seconds": took}


def read(
    where: Space,
    name: str = "reader-1",
    commit_every: int = COMMIT_EVERY,
    partition: int | None = None,
    crash_at: str | None = None,
    stop_when_idle: float | None = None,
    trace: str | None = None,
    guarantee: str = "exactly-once",
) -> int:
    """A reader. It joins the group, and runs until Ctrl+C, or until it has been idle for a while."""
    trace_file = open(trace, "a", encoding="utf-8") if trace else None
    counted = 0

    def watch(what: str, **details) -> None:
        nonlocal counted
        if what == "counted":
            counted += 1
            if trace_file:  # one line per transaction: its id, and the time now
                trace_file.write(f"{details['event']['transaction_id']},{time.time():.6f}\n")
                trace_file.flush()

    def between(event: dict) -> None:
        if event["transaction_id"] == crash_at:
            os._exit(CRASH_EXIT_CODE)  # stop at once, as a power cut would: nothing is committed

    reader = KafkaReader(where, name, None if partition is None else (partition,), commit_every, between, watch, guarantee=guarantee)
    stopping = []
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(True))
    print(f"{name}: reading {where.topic} in group {where.group}. Stop with Ctrl+C.", flush=True)
    idle_since, last, owned = time.monotonic(), 0, None
    try:
        while not stopping:
            batch = reader.consumer.consume(num_messages=200, timeout=0.2)
            for record in batch:
                if not record.error():
                    reader._one(record)
            if reader.assignment() != owned:
                owned = reader.assignment()
                print(f"{name}: I now read partitions {owned}", flush=True)
            if counted != last:
                idle_since, last = time.monotonic(), counted
            elif stop_when_idle is not None and time.monotonic() - idle_since >= stop_when_idle:
                break
    except KeyboardInterrupt:
        pass
    reader.close(commit=True)  # a tidy stop: commit what was counted
    print(f"{name}: stopped tidily after {counted} transactions.", flush=True)
    return 0
