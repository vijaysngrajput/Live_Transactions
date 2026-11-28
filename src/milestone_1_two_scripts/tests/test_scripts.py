"""The two scripts as two real programs: a real process, a real crash, a real connection."""

import json
import socket
import subprocess
import sys
import threading
import time

from compare import tables
from generator import play as stream
from generator.planted import at
from marigold_pipeline import direct, log_file, scripts
from marigold_pipeline.config import MILESTONE_DIR

UNTIL = at(11, 34)


def reader(where, *more):
    command = [sys.executable, "-m", "marigold_pipeline", "--data", str(where.folder), "read", "--from", "file", *more]
    return subprocess.run(command, cwd=MILESTONE_DIR, capture_output=True, text=True, timeout=60)


def counted(where) -> int:
    return sum(w["transactions"] for w in tables.read_sqlite(where.database)["wallet_balance"].values())


def test_a_real_reader_follows_the_file_and_stops_when_told(where):
    sent = scripts.send(where, "file", speed=5000.0, end=UNTIL, quiet=True)["sent"]
    done = reader(where, "--stop-when-idle", "0.3")
    assert done.returncode == 0 and "following events.log from place 0" in done.stdout
    assert counted(where) == sent == len(stream.in_order(end=UNTIL))
    assert log_file.lines_waiting(where.events_file, log_file.read_place(where.place_file)) == 0


def test_a_real_crash_between_the_two_lines_counts_one_transaction_twice(where):
    sent = scripts.send(where, "file", speed=5000.0, end=UNTIL, quiet=True)["sent"]
    victim = stream.in_order(end=UNTIL)[10].transaction_id
    crashed = reader(where, "--save-place", "after", "--crash-at", victim, "--stop-when-idle", "0.3")
    assert crashed.returncode == scripts.CRASH_EXIT_CODE and counted(where) == 11
    again = reader(where, "--save-place", "after", "--stop-when-idle", "0.3")
    assert again.returncode == 0 and counted(where) == sent + 1


def test_a_real_crash_with_the_place_saved_first_loses_one_transaction(where):
    sent = scripts.send(where, "file", speed=5000.0, end=UNTIL, quiet=True)["sent"]
    victim = stream.in_order(end=UNTIL)[10].transaction_id
    assert reader(where, "--save-place", "before", "--crash-at", victim, "--stop-when-idle", "0.3").returncode == 86
    assert reader(where, "--save-place", "before", "--stop-when-idle", "0.3").returncode == 0
    assert counted(where) == sent - 1


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_the_direct_link_delivers_while_the_reader_listens_and_loses_when_it_does_not(where):
    port = free_port()
    lines = [t.line() for t in stream.in_order(end=at(11, 31))]
    received = []

    class Recorder:
        def receive(self, line):
            received.append(json.loads(line)["transaction_id"])

    server = direct.listen(Recorder(), port)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        assert all(direct.send(line, port) for line in lines[:5])
    finally:
        server.shutdown()
        server.server_close()
    time.sleep(0.05)
    assert direct.send(lines[5], port) is False  # nobody is listening: this message is gone
    assert received == [json.loads(line)["transaction_id"] for line in lines[:5]]


def test_the_sender_counts_what_it_lost_on_the_direct_link(where):
    port = free_port()
    first_minute = len(stream.in_order(end=at(11, 31)))
    assert scripts.send(where, "direct", speed=5000.0, end=at(11, 31), port=port, quiet=True) == {
        "sent": first_minute, "lost": first_minute,
    }  # fmt: skip
    command = [sys.executable, "-m", "marigold_pipeline", "--data", str(where.folder), "read", "--from", "direct", "--port", str(port)]
    listening = subprocess.Popen(command, cwd=MILESTONE_DIR, stdout=subprocess.PIPE, text=True)
    try:
        assert "listening" in listening.stdout.readline()
        assert scripts.send(where, "direct", speed=5000.0, end=at(11, 31), port=port, quiet=True)["lost"] == 0
    finally:
        listening.terminate()
        listening.wait(timeout=10)
    assert counted(where) == first_minute
