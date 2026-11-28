"""Play the fixed stream through this milestone's two scripts, on the stream's own clock.

`play` is one loop. It takes the messages in the order the phones sent them. For each one it
looks at the message's `sent_time`, asks the drill whether the reader is running at that
moment, and hands the message over. Nothing waits and nothing sleeps, so the 90 minutes of
the stream take about a second, and every run gives the same numbers.

The sender and the reader used here are the same code that runs as two real scripts
(see __main__.py). Only the clock is different.

    pipeline "direct"   sender -> reader, with nothing between them
    pipeline "file"     sender -> events file -> reader, which remembers its place
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime

from compare import tables
from compare.compare import compare
from drills.plan import NO_DRILL, Drill
from generator import play as stream
from marigold_pipeline import log_file
from marigold_pipeline.config import Paths, paths
from marigold_pipeline.reader import DirectReader, FileReader, ReaderCrashed, nothing

PIPELINES = ("direct", "file")


@dataclass
class Run:
    pipeline: str
    save_place: str
    drill: Drill
    sent: int = 0
    lost_at_the_door: int = 0  # direct only: sent while nobody was listening
    counted: int = 0  # how many times the reader added a transaction to the store
    crashes: int = 0
    starts: int = 0  # how many times the reader was started
    result: dict = field(default_factory=dict)  # what the compare script says at the end

    def describe(self) -> str:
        how = "sender -> reader" if self.pipeline == "direct" else "sender -> file -> reader"
        if self.pipeline == "file":
            how += {
                "after": ", place saved after counting",
                "before": ", place saved before counting",
                "never": ", place never saved",
            }[self.save_place]
        return how


def play(
    pipeline: str = "file",
    save_place: str = "after",
    drill: Drill = NO_DRILL,
    folder: Paths | str | None = None,
    until: datetime | None = None,
    watch: Callable = nothing,
) -> Run:
    """Play the stream once, from nothing, and hold the dashboard against the answer key."""
    if pipeline not in PIPELINES:
        raise ValueError(f"pipeline is one of {PIPELINES}")
    where = folder if isinstance(folder, Paths) else paths(folder)
    where.reset()
    run = Run(pipeline, save_place, drill)
    crashed_on: set[str] = set()

    def see(what: str, **details) -> None:
        if what == "counted":
            run.counted += 1
        watch(what, **details)

    def between(event: dict) -> None:
        """Called between the reader's two lines. The drill decides if the reader dies here."""
        if event["transaction_id"] in drill.crash_on and event["transaction_id"] not in crashed_on:
            crashed_on.add(event["transaction_id"])  # an accident happens once
            raise ReaderCrashed(event["transaction_id"])

    def start():
        run.starts += 1
        if pipeline == "direct":
            return DirectReader(where, watch=see)
        return FileReader(where, save_place, between=between, watch=see)

    def read(reader):
        """Let the file reader read what is new. If it crashes, start it again, as an operator would."""
        while True:
            try:
                reader.read_new()
                return reader
            except ReaderCrashed as crash:
                run.crashes += 1
                see("crashed", transaction_id=str(crash))
                reader.close()
                reader = start()

    reader, running = start(), True
    for message in stream.in_order(end=until):
        now = message.sent_time
        if running and drill.reader_is_down(now):
            reader.close()
            running = False
            see("stopped", at=now)
        elif not running and not drill.reader_is_down(now):
            reader, running = start(), True
            if pipeline == "file":
                reader = read(reader)  # first, everything it missed

        line = message.line()
        run.sent += 1
        see("sent", message=message)
        if pipeline == "direct":
            if running:
                reader.receive(line)
            else:
                run.lost_at_the_door += 1
                see("lost_at_the_door", message=message)
        else:
            log_file.append(where.events_file, line)
            if running:
                reader = read(reader)

    if not running:  # the stream ended while the reader was down
        reader = start()
        if pipeline == "file":
            reader = read(reader)
    reader.close()
    run.result = compare(tables.read_sqlite(where.database))
    return run
