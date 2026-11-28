"""The file between the two scripts.

Two rules make this file useful:

1. A line is only ever added at the end. Nothing is changed, and nothing is removed.
2. A reader never takes a line away. It only remembers how far it has read.

So the file can be read again from any place, by any number of readers. A file used this
way has a name: a log. A reader's place in it is called an offset. Here the offset is a
number of bytes from the start of the file.
"""

from collections.abc import Iterator
from pathlib import Path


def append(events_file: Path, line: str) -> None:
    """Add one message at the end of the file."""
    with open(events_file, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def read_from(events_file: Path, place: int) -> Iterator[tuple[str, int]]:
    """Every whole line after `place`. With each line comes the place just after it."""
    if not events_file.exists():
        return
    with open(events_file, "rb") as f:
        f.seek(place)
        for raw in f:
            if not raw.endswith(b"\n"):
                return  # the sender is in the middle of writing this line. Read it next time
            place += len(raw)
            yield raw.decode("utf-8").rstrip("\n"), place


def read_place(place_file: Path) -> int:
    """The saved place. No file means the reader has never read anything: start at 0."""
    return int(place_file.read_text()) if place_file.exists() else 0


def save_place(place_file: Path, place: int) -> None:
    """Write the place to a new file, then swap it in. A crash never leaves half a number."""
    new = place_file.with_suffix(".new")
    new.write_text(str(place))
    new.replace(place_file)


def lines_waiting(events_file: Path, place: int) -> int:
    """How many whole lines are in the file after `place`: how far behind a reader is."""
    return sum(1 for _ in read_from(events_file, place))
