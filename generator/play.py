"""Play the fixed stream: at real speed, faster, or at a set number per second.

A pipeline never imports the transactions. It is handed lines of JSON, one per message,
by one of the three functions here.

    in_order()            every message at once, in the order it was sent. For a run that
                          must give the same numbers every time.
    at_speed(speed)       the same messages, each at its own moment. speed=1 is real time:
                          the 90 minutes of the stream take 90 minutes. speed=60 takes 90 seconds.
    at_rate(per_second)   for load. The stream is repeated with new ids, at a steady rate.
"""

import json
import time
from collections.abc import Iterator
from datetime import datetime

from generator.catalog import STREAM_START
from generator.generate import Transaction, messages


def in_order(start: datetime | None = None, end: datetime | None = None) -> list[Transaction]:
    """The messages sent from `start` up to, and not including, `end`."""
    return [
        t for t in messages()
        if (start is None or t.sent_time >= start) and (end is None or t.sent_time < end)
    ]  # fmt: skip


def at_speed(
    speed: float = 1.0,
    start: datetime | None = None,
    end: datetime | None = None,
    sleep=time.sleep,
    clock=time.monotonic,
) -> Iterator[Transaction]:
    """Give each message at its own moment. The stream's clock runs `speed` times faster than yours."""
    first = start or STREAM_START
    began = clock()
    for t in in_order(start, end):
        wait = (t.sent_time - first).total_seconds() / speed - (clock() - began)
        if wait > 0:
            sleep(wait)
        yield t


def at_rate(
    per_second: float, seconds: float, sleep=time.sleep, clock=time.monotonic
) -> Iterator[str]:
    """Lines of JSON at a steady rate, for load. Every line has an id that was never used before."""
    stream = messages()
    total = int(per_second * seconds)
    began = clock()
    for n in range(total):
        message = stream[n % len(stream)].message()
        message["transaction_id"] = f"{message['transaction_id']}-L{n // len(stream):03d}"
        wait = n / per_second - (clock() - began)
        if wait > 0.002:
            sleep(wait)
        yield json.dumps(message)
