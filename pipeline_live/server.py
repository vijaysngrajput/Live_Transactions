"""The live page: watch the stream play, and stop the reader yourself.

    uv run python pipeline_live/server.py     then your browser opens http://127.0.0.1:8045

Nothing else needs to be running. No Docker.

It runs the real code of milestone 1: the same reader, the same events file, the same store.
The fourth choice, "finished", runs the finished logic of pipeline_live/finished.py.

Two things are special here:

- The clock is yours. A button stops the reader at the moment you choose, so your numbers
  are your own. The drills stop it at fixed moments, and always give the same numbers.
- Everything it makes is in data/live/. It touches nothing else.

One thread does all the work: it sends the messages that are due, and lets the reader read.
The web server only asks it to do things, and reads the tables.
"""

import json
import os
import queue
import sys
import threading
import time
import webbrowser
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parent
for folder in (PROJECT / "src" / "milestone_1_two_scripts", PROJECT):  # milestone 1's real code
    if str(folder) not in sys.path:
        sys.path.insert(0, str(folder))

from compare import tables  # noqa: E402
from compare.compare import compare, load_key  # noqa: E402
from generator import play as stream  # noqa: E402
from generator import truth  # noqa: E402
from generator.catalog import STREAM_END, STREAM_START, minute_text, money  # noqa: E402
from marigold_pipeline import log_file  # noqa: E402
from marigold_pipeline.config import Paths  # noqa: E402
from marigold_pipeline.reader import DirectReader, FileReader, ReaderCrashed  # noqa: E402
from pipeline_live import finished  # noqa: E402

PORT = int(os.environ.get("MARIGOLD_LIVE_PORT", "8045"))
DATA = Path(os.environ.get("MARIGOLD_LIVE_DATA", PROJECT / "data" / "live"))
STREAM_SECONDS = (STREAM_END - STREAM_START).total_seconds()
MAX_SPEED = 10000

PIPELINES = {
    "direct": {
        "name": "Two scripts, nothing between them",
        "transport": "Nothing",
        "transport_note": "The sender hands each message straight to the reader",
        "processor_note": "It counts each message it is handed",
    },
    "file-after": {
        "name": "A file between them. The reader counts, then saves its place",
        "transport": "A file: events.log",
        "transport_note": "Every message is one line, added at the end",
        "processor_note": "1. count  2. save the place",
    },
    "file-before": {
        "name": "A file between them. The reader saves its place, then counts",
        "transport": "A file: events.log",
        "transport_note": "Every message is one line, added at the end",
        "processor_note": "1. save the place  2. count",
    },
    "finished": {
        "name": "The finished logic",
        "transport": "A file: events.log",
        "transport_note": "Every message is one line, added at the end",
        "processor_note": "The count and the place are saved together",
    },
}


class Refused(Exception):
    """A request that makes no sense. The page shows the message."""


class Live:
    """The stream, the reader and the store, driven by one thread."""

    def __init__(self, data: Path = DATA, tick: float = 0.02):
        self.paths = Paths(Path(data))
        self.tick = tick
        self.messages = stream.in_order()
        self.key = load_key()
        self.lock = threading.RLock()
        self.jobs: queue.Queue = queue.Queue()
        self.reader = None
        self.alive = True
        ready = threading.Event()
        self.thread = threading.Thread(target=self._loop, args=(ready,), daemon=True)
        self.thread.start()
        ready.wait(10)

    # ---- The one thread that works ---------------------------------------------------

    def _loop(self, ready: threading.Event) -> None:
        # The reader and its database belong to this thread, from the first moment.
        with self.lock:
            self._reset("file-after", 60.0)
        ready.set()
        last = time.monotonic()
        while self.alive:
            while True:
                try:
                    job, done = self.jobs.get_nowait()
                except queue.Empty:
                    break
                with self.lock:
                    try:
                        job()
                    except Refused as refused:
                        done.error = refused
                done.set()
            now = time.monotonic()
            with self.lock:
                self._step(now - last)
            last = now
            time.sleep(self.tick)
        with self.lock:
            self._close_reader()

    def _step(self, seconds_passed: float) -> None:
        """Send the messages that are due, then let the reader read what is new."""
        if self.playing:
            self.seconds = min(STREAM_SECONDS, self.seconds + seconds_passed * self.speed)
            while self.index < len(self.messages):
                message = self.messages[self.index]
                if (message.sent_time - STREAM_START).total_seconds() > self.seconds:
                    break
                self._send(message.line())
                self.index += 1
            if self.seconds >= STREAM_SECONDS:
                self.playing, self.ended = False, True
        if self.pipeline == "direct":
            return
        if self.reader is not None:
            try:
                self.reader.read_new()
            except (ReaderCrashed, finished.ReaderCrashed):
                # The reader died between its two lines. Start a new one at once, as an
                # operator would. It reads its saved place, exactly as a new process does.
                self.crashes += 1
                self._close_reader()
                self._start_reader()
            if self.reader is not None:
                self.place = self.reader.place
        self.lag = log_file.lines_waiting(self.paths.events_file, self.place)

    def _send(self, line: str) -> None:
        self.sent += 1
        if self.pipeline != "direct":
            log_file.append(self.paths.events_file, line)
        elif self.reader is not None:
            self.reader.receive(line)
        else:
            self.lost_at_the_door += 1  # nobody is listening, and there is nowhere to put it

    def _watch(self, what: str, **details) -> None:
        if what == "counted":
            self.counted += 1

    def _between(self, event: dict) -> None:
        """Called between the reader's two lines. The crash button arms it, once."""
        if self.armed:
            self.armed = False
            self.crashed_on = event["transaction_id"]
            if self.pipeline == "finished":
                raise finished.ReaderCrashed(event["transaction_id"])
            raise ReaderCrashed(event["transaction_id"])

    def _start_reader(self) -> None:
        self.starts += 1
        if self.pipeline == "direct":
            self.reader = DirectReader(self.paths, watch=self._watch)
        elif self.pipeline == "finished":
            self.reader = finished.FinishedReader(self.paths.folder, self._between, self._watch)
        else:
            save_place = self.pipeline.split("-")[1]  # "after" or "before"
            self.reader = FileReader(self.paths, save_place, self._between, self._watch)

    def _close_reader(self) -> None:
        if self.reader is not None:
            self.reader.close()
            self.reader = None

    def _reset(self, pipeline: str, speed: float) -> None:
        self._close_reader()
        self.paths.reset()
        self.pipeline, self.speed = pipeline, speed
        self.playing = self.ended = self.armed = False
        self.seconds = 0.0
        self.index = self.sent = self.counted = self.lost_at_the_door = 0
        self.crashes = self.starts = self.lag = self.place = 0
        self.crashed_on = None
        self._start_reader()

    # ---- What the buttons ask for ----------------------------------------------------

    def _ask(self, job) -> None:
        """Hand a job to the working thread, and wait until it is done."""
        done = threading.Event()
        done.error = None
        self.jobs.put((job, done))
        if not done.wait(10):
            raise Refused("The live pipeline did not answer. Stop the server and start it again.")
        if done.error:
            raise done.error

    @staticmethod
    def _speed(value, default: float) -> float:
        if value is None:
            return default
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise Refused("speed must be a number, such as 60.")
        if not 0 < value <= MAX_SPEED:
            raise Refused(f"speed must be above 0 and at most {MAX_SPEED}.")
        return float(value)

    def play(self, speed=None) -> None:
        def job() -> None:
            if self.ended:
                raise Refused("The stream has ended. Press Reset to play it again.")
            self.speed = self._speed(speed, self.speed)
            self.playing = True

        self._ask(job)

    def pause(self) -> None:
        def job() -> None:
            self.playing = False

        self._ask(job)

    def stop_reader(self) -> None:
        def job() -> None:
            if self.reader is None:
                raise Refused("The reader is already stopped.")
            self._close_reader()

        self._ask(job)

    def start_reader(self) -> None:
        def job() -> None:
            if self.reader is not None:
                raise Refused("The reader is already running.")
            self._start_reader()

        self._ask(job)

    def crash_reader(self) -> None:
        def job() -> None:
            if self.pipeline == "direct":
                raise Refused(
                    "This reader saves no place, so it has no two lines to crash between. "
                    "Stop it with the other button."
                )
            if self.reader is None:
                raise Refused("The reader is stopped. Start it first.")
            self.armed = True  # it dies on the next transaction it works on

        self._ask(job)

    def reset(self, pipeline=None, speed=None) -> None:
        def job() -> None:
            chosen = self.pipeline if pipeline is None else pipeline
            if chosen not in PIPELINES:
                raise Refused(f"pipeline is one of: {', '.join(PIPELINES)}.")
            self._reset(chosen, self._speed(speed, self.speed))

        self._ask(job)

    def close(self) -> None:
        self.alive = False
        self.thread.join(5)

    # ---- What the page shows ---------------------------------------------------------

    def state(self) -> dict:
        with self.lock:
            now = STREAM_START + timedelta(seconds=self.seconds)
            sent = self.messages[: self.index]
            shown = {
                "clock": now.strftime("%H:%M:%S"),
                "day": "Friday 27 November 2026",
                "playing": self.playing,
                "ended": self.ended,
                "speed": self.speed,
                "pipeline": self.pipeline,
                **PIPELINES[self.pipeline],
                "reader": "running" if self.reader is not None else "stopped",
                "crash_armed": self.armed,
                "crashed_on": self.crashed_on,
                "sent": self.sent,
                "total": len(self.messages),
                "counted": self.counted,
                "lost_at_the_door": self.lost_at_the_door,
                "crashes": self.crashes,
                "starts": self.starts,
                "lag": self.lag,
            }
            made = tables.read_sqlite(self.paths.database)

        # The answer key for what has been sent so far, worked out from what really happened.
        key_so_far = {
            "money_per_minute": truth.money_per_minute(sent),
            "wallet_balance": truth.wallet_balance(sent),
        }
        result = compare(made, key_so_far)
        # With a file between the scripts, a line that is not read yet is not lost. It waits.
        shown["settled"] = shown["pipeline"] == "direct" or (
            shown["reader"] == "running" and shown["lag"] == 0
        )
        shown["counts"] = {
            "lost": result["lost"],
            "doubled": result["doubled"],
            "wrong_minute": result["wrong_minute"],
        }
        shown["equal"] = result["equal"]
        shown["store"] = {
            "minute_rows": len(made["money_per_minute"]),
            "wallets": len(made["wallet_balance"]),
        }

        def one_minute(moment) -> dict:
            minute = minute_text(moment)
            got = [r for (m, _), r in made["money_per_minute"].items() if m == minute]
            right = [r for (m, _), r in self.key["money_per_minute"].items() if m == minute]
            row = {
                "minute": minute[-5:],
                "dashboard_payments": sum(r["payments"] for r in got),
                "dashboard_cents": sum(r["amount_cents"] for r in got),
                "key_payments": sum(r["payments"] for r in right),
                "key_cents": sum(r["amount_cents"] for r in right),
            }
            row["dashboard"], row["key"] = money(row["dashboard_cents"]), money(row["key_cents"])
            row["equal"] = (row["dashboard_payments"], row["dashboard_cents"]) == (
                row["key_payments"], row["key_cents"],
            )  # fmt: skip
            return row

        this_minute = now.replace(second=0, microsecond=0)
        full = int((this_minute - STREAM_START).total_seconds() // 60)  # minutes that have ended
        shown["minutes"] = [
            one_minute(this_minute - timedelta(minutes=n)) for n in range(1, min(full, 10) + 1)
        ]
        shown["last_minute"] = shown["minutes"][0] if shown["minutes"] else None
        return shown


def make_handler(live: Live):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args) -> None:  # keep the terminal quiet
            pass

        def _send(self, status: int, body: bytes, kind: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, value, status: int = 200) -> None:
            self._send(status, json.dumps(value).encode("utf-8"), "application/json")

        def do_GET(self) -> None:
            if self.path in ("/", "/index.html"):
                self._send(200, (HERE / "index.html").read_bytes(), "text/html; charset=utf-8")
            elif self.path == "/state":
                self._json(live.state())
            else:
                self._json({"error": "There is no such page."}, 404)

        def do_POST(self) -> None:
            try:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
                if not isinstance(body, dict):
                    raise ValueError
            except ValueError:
                self._json({"error": "The request must be a JSON object."}, 400)
                return
            try:
                if self.path == "/play":
                    live.play(body.get("speed"))
                elif self.path == "/pause":
                    live.pause()
                elif self.path == "/stop-reader":
                    live.stop_reader()
                elif self.path == "/start-reader":
                    live.start_reader()
                elif self.path == "/crash-reader":
                    live.crash_reader()
                elif self.path == "/reset":
                    live.reset(body.get("pipeline"), body.get("speed"))
                else:
                    self._json({"error": "There is no such button."}, 404)
                    return
            except Refused as refused:
                self._json({"error": str(refused)}, 400)
                return
            self._json(live.state())

    return Handler


def create_server(port: int = PORT, data: Path = DATA) -> ThreadingHTTPServer:
    live = Live(data)
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(live))
    server.live = live
    return server


def main() -> None:
    server = create_server()
    print(f"The live page is at http://127.0.0.1:{PORT}          Stop it with Ctrl+C.")
    if not os.environ.get("MARIGOLD_LIVE_NO_BROWSER"):
        threading.Timer(1.0, lambda: webbrowser.open(f"http://127.0.0.1:{PORT}")).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.live.close()
        server.server_close()
        print("\nStopped.")


if __name__ == "__main__":
    main()
