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


DRILLS = {"none": lambda: NO_DRILL, "stop-the-reader": stop_the_reader, "crash-the-reader": crash_the_reader}


def get(name: str) -> Drill:
    return DRILLS[name]()
