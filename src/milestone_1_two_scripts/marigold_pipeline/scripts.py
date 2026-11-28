"""The two scripts as two real, long-running programs.

A stream has no end, so its programs have no end either. Each of these runs until you stop
it with Ctrl+C. Start the reader in one terminal and the sender in another:

    uv run python -m marigold_pipeline read --from file
    uv run python -m marigold_pipeline send --to file --speed 60

Here the clock is your computer's. `--speed 60` plays one minute of the stream every second.
"""

import json
import os
import time
from datetime import datetime

from generator import play as stream
from marigold_pipeline import direct, log_file
from marigold_pipeline.config import PORT, Paths
from marigold_pipeline.reader import DirectReader, FileReader

CRASH_EXIT_CODE = 86


def send(
    where: Paths,
    to: str,
    speed: float = 60.0,
    start: datetime | None = None,
    end: datetime | None = None,
    rate: float | None = None,
    seconds: float = 5.0,
    port: int = PORT,
    quiet: bool = False,
) -> dict:
    """The sender. It plays the stream at `speed`, or sends load at `rate` messages per second."""
    where.folder.mkdir(parents=True, exist_ok=True)
    sent = lost = 0
    lines = (
        stream.at_rate(rate, seconds)
        if rate
        else (t.line() for t in stream.at_speed(speed, start, end))
    )
    for line in lines:
        if to == "file":
            log_file.append(where.events_file, line)
        elif not direct.send(line, port):
            lost += 1
            if not quiet:
                print(f"nobody is listening: lost {json.loads(line)['transaction_id']}", flush=True)
        sent += 1
    if not quiet:
        print(f"sender: {sent} messages sent" + (f", {lost} of them lost" if to == "direct" else "."))
    return {"sent": sent, "lost": lost}


def read(
    where: Paths,
    source: str,
    save_place: str = "after",
    crash_at: str | None = None,
    stop_when_idle: float | None = None,
    trace: str | None = None,
    poll: float = 0.05,
    port: int = PORT,
) -> int:
    """The reader. It runs until Ctrl+C, or until it has been idle for `stop_when_idle` seconds."""
    trace_file = open(trace, "a", encoding="utf-8") if trace else None

    def watch(what: str, **details) -> None:
        if what == "counted" and trace_file:  # one line per transaction: its id, and the time now
            trace_file.write(f"{details['event']['transaction_id']},{time.time():.6f}\n")
            trace_file.flush()

    def between(event: dict) -> None:
        if event["transaction_id"] == crash_at:
            os._exit(CRASH_EXIT_CODE)  # stop at once, as a power cut would: nothing is tidied up

    if source == "direct":
        reader = DirectReader(where, watch=watch)
        server = direct.listen(reader, port)
        print(f"reader: listening on port {port}. Stop with Ctrl+C.", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        return 0

    reader = FileReader(where, save_place, between=between, watch=watch)
    print(f"reader: following {where.events_file.name} from place {reader.place}. Stop with Ctrl+C.", flush=True)
    idle_since = time.monotonic()
    try:
        while True:
            if reader.read_new():
                idle_since = time.monotonic()
            elif stop_when_idle is not None and time.monotonic() - idle_since >= stop_when_idle:
                return 0
            else:
                time.sleep(poll)  # nothing new. Look again in a moment
    except KeyboardInterrupt:
        return 0

