"""The reader: the script that adds up.

Two readers are here, and they are the two halves of this milestone.

`DirectReader` is handed each message by the sender, with nothing between them. If the reader
is not running, the message is gone.

`FileReader` follows the events file. For every line it does two things:

    count the transaction      (write to the store)
    save its place             (so a restart carries on from here)

These are two writes to two different files. A crash can fall between them. `save_place` says
which of the two comes first, and that one word decides what a crash costs:

    "after"    count, then save the place.   A crash counts the transaction twice.  At-least-once.
    "before"   save the place, then count.   A crash loses the transaction.         At-most-once.
    "never"    keep the place in memory.     A restart counts everything again.
"""

import json
from collections.abc import Callable

from marigold_pipeline import log_file
from marigold_pipeline.config import Paths
from marigold_pipeline.store import Store


class ReaderCrashed(Exception):
    """The reader stopped between its two lines. A drill raises this at a known transaction."""


def nothing(*args, **details) -> None:
    pass


class DirectReader:
    def __init__(self, paths: Paths, watch: Callable = nothing):
        self.store = Store(paths.database)
        self.watch = watch

    def receive(self, line: str) -> None:
        event = json.loads(line)
        self.store.count(event)
        self.watch("counted", event=event)

    def close(self) -> None:
        self.store.close()


class FileReader:
    def __init__(
        self,
        paths: Paths,
        save_place: str = "after",
        between: Callable = nothing,
        watch: Callable = nothing,
    ):
        if save_place not in ("after", "before", "never"):
            raise ValueError("save_place is 'after', 'before' or 'never'")
        self.paths = paths
        self.save_place = save_place
        self.between = between  # called between the two lines. A drill makes it crash
        self.watch = watch
        self.store = Store(paths.database)
        # A reader that starts reads its saved place. With "never" there is none: it starts at 0.
        self.place = log_file.read_place(paths.place_file) if save_place != "never" else 0
        self.watch("started", place=self.place)

    def read_new(self) -> int:
        """Read every line that is new since the last time. Returns how many."""
        done = 0
        for line, next_place in log_file.read_from(self.paths.events_file, self.place):
            event = json.loads(line)
            if self.save_place == "before":
                self._save(next_place)        # 1. save the place
                self.between(event)           #    a crash here loses the transaction
                self._count(event)            # 2. count
            else:
                self._count(event)            # 1. count
                self.between(event)           #    a crash here counts the transaction twice
                self._save(next_place)        # 2. save the place
            done += 1
        return done

    def _count(self, event: dict) -> None:
        self.store.count(event)
        self.watch("counted", event=event)

    def _save(self, place: int) -> None:
        self.place = place
        if self.save_place != "never":
            log_file.save_place(self.paths.place_file, place)
            self.watch("place_saved", place=place)

    def behind(self) -> int:
        """Lag: how many lines are in the file that this reader has not read yet."""
        return log_file.lines_waiting(self.paths.events_file, self.place)

    def close(self) -> None:
        self.store.close()
