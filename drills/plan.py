"""What each drill does, and at which moment of the stream.

A drill stops a part of the pipeline on purpose. It always does so at the same moment of the
stream, so everybody who runs it gets the same numbers.

The moments are on the stream's own clock: the `sent_time` of the messages. They are not
times on your computer. So a drill gives the same result at any playing speed.
"""

from dataclasses import dataclass
from datetime import datetime

from generator import cases, planted


@dataclass(frozen=True)
class Drill:
    name: str
    title: str
    # The reader is not running from the first moment up to, and not including, the second.
    reader_down: tuple[datetime, datetime] | None = None
    # The reader crashes between its two lines while it works on each of these transactions.
    crash_on: tuple[str, ...] = ()
    # From milestone 2. One reader of several is down for a while: the one that reads the
    # partition where this transaction is.
    one_reader_down: tuple[datetime, datetime] | None = None
    its_partition_has: str = ""
    # A second reader joins the consumer group at this moment.
    reader_joins_at: datetime | None = None
    # One message of the stream is cut off, so it is not valid JSON.
    broken_message: bool = False

    def reader_is_down(self, now: datetime) -> bool:
        return bool(self.reader_down) and self.reader_down[0] <= now < self.reader_down[1]


NO_DRILL = Drill("none", "A quiet day: nothing is stopped")


def stop_the_reader() -> Drill:
    return Drill(
        "stop-the-reader",
        "The reader is stopped for ten seconds, from 12:20:00 to 12:20:10",
        reader_down=(planted.READER_DOWN_FROM, planted.READER_DOWN_UNTIL),
    )


def crash_the_reader() -> Drill:
    return Drill(
        "crash-the-reader",
        "The reader crashes three times, each time between its two lines",
        crash_on=tuple(t.transaction_id for t in cases.crash_transactions()),
    )


def stop_one_reader() -> Drill:
    return Drill(
        "stop-one-reader",
        "One reader of three is stopped for ten seconds, from 12:12:00 to 12:12:10",
        one_reader_down=(planted.ONE_READER_DOWN_FROM, planted.ONE_READER_DOWN_UNTIL),
        its_partition_has="W090-0003",  # the top-up of $50.00, 1.2 seconds before the payment of $36.40
    )


def a_reader_joins() -> Drill:
    return Drill(
        "a-reader-joins",
        "A second reader joins the group at 12:20:33, while the first has work it has not committed",
        reader_joins_at=planted.READER_JOINS_AT,
    )


def a_broken_message() -> Drill:
    return Drill(
        "a-broken-message",
        "One message, sent at 12:27:07, is cut off in the middle. It is not valid JSON",
        broken_message=True,
    )


DRILLS = {
    "none": lambda: NO_DRILL,
    "stop-the-reader": stop_the_reader,
    "crash-the-reader": crash_the_reader,
    "stop-one-reader": stop_one_reader,
    "a-reader-joins": a_reader_joins,
    "a-broken-message": a_broken_message,
}


def get(name: str) -> Drill:
    return DRILLS[name]()
