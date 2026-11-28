"""The live page: its server, its buttons and its numbers.

Each test starts its own server on a free port, with its own data folder. Nothing waits a
fixed time: a test waits for a state, and fails after ten seconds without it.
"""

import json
import re
import threading
import time
import urllib.error
import urllib.request

import pytest

from pipeline_live import server as live_server

FAST = 3000  # the 90 minutes of the stream in about two seconds


@pytest.fixture
def live(tmp_path):
    server = live_server.create_server(port=0, data=tmp_path / "live")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"

    def call(path: str, body: dict | None = None, raw: bytes | None = None):
        data = raw if raw is not None else (None if body is None else json.dumps(body).encode())
        try:
            with urllib.request.urlopen(urllib.request.Request(base + path, data=data)) as answer:
                text = answer.read().decode()
                return answer.status, json.loads(text) if path != "/" else text
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read().decode())

    def wait(condition, what: str) -> dict:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            state = call("/state")[1]
            if condition(state):
                return state
            time.sleep(0.02)
        raise AssertionError(f"never happened: {what}. Last state: {state}")

    call.wait = wait
    call.finished = lambda: wait(
        lambda s: s["ended"] and s["lag"] == 0 and s["reader"] == "running", "the stream ended"
    )
    yield call
    server.shutdown()
    server.live.close()
    server.server_close()


def test_the_page_is_one_self_contained_file(live):
    status, html = live("/")
    assert status == 200 and "Stop the reader" in html
    assert not re.search(r'(src|href)="https?://', html)
    assert "<script src" not in html and "<link " not in html
    for box in ("Phones", "Transport", "Processor", "Store", "Dashboard"):
        assert f'<span class="role">{box}</span>' in html


def test_the_state_at_the_start(live):
    status, state = live("/state")
    assert status == 200
    assert state["clock"] == "11:30:00" and state["total"] == 1561
    assert (state["playing"], state["ended"], state["reader"]) == (False, False, "running")
    assert state["pipeline"] == "file-after" and state["speed"] == 60
    assert state["counts"] == {"lost": 0, "doubled": 0, "wrong_minute": 0}
    assert state["minutes"] == [] and state["last_minute"] is None
    for key in ("sent", "counted", "lost_at_the_door", "crashes", "starts", "lag", "settled",
                "equal", "store", "transport", "crash_armed"):  # fmt: skip
        assert key in state


def test_the_finished_logic_ends_at_zero_whatever_you_do(live):
    live("/reset", {"pipeline": "finished", "speed": FAST})
    live("/play", {})
    live.wait(lambda s: s["sent"] >= 200, "200 messages sent")
    assert live("/stop-reader", {})[0] == 200
    waiting = live.wait(lambda s: s["sent"] >= 500, "500 messages sent")
    assert waiting["lag"] > 0 and waiting["settled"] is False  # they wait. They are not lost
    live("/start-reader", {})
    live("/crash-reader", {})
    state = live.finished()
    assert state["crashes"] == 1 and state["starts"] == 3
    assert state["counts"] == {"lost": 0, "doubled": 0, "wrong_minute": 0}
    assert state["equal"] and state["settled"] and state["counted"] == state["sent"] == 1561
    assert state["clock"] == "13:00:00" and len(state["minutes"]) == 10
    assert all(row["equal"] for row in state["minutes"])
    assert state["last_minute"]["minute"] == "12:59"


def test_with_nothing_between_the_scripts_a_stopped_reader_loses_messages(live):
    live("/reset", {"pipeline": "direct", "speed": FAST})
    live("/stop-reader", {})
    live("/play", {})
    live.wait(lambda s: s["sent"] >= 300, "300 messages sent")
    live("/start-reader", {})
    state = live.finished()
    assert state["transport"] == "Nothing"
    assert state["lost_at_the_door"] >= 300
    assert state["counts"]["lost"] == state["lost_at_the_door"]  # gone, and it never comes back
    assert state["counted"] == 1561 - state["lost_at_the_door"]
    assert state["counts"]["doubled"] == 0 and not state["equal"]


def test_with_a_file_between_them_a_stopped_reader_loses_nothing(live):
    live("/reset", {"pipeline": "file-after", "speed": FAST})
    live("/stop-reader", {})
    live("/play", {})
    live.wait(lambda s: s["sent"] >= 300 and s["lag"] >= 300, "300 lines wait in the file")
    live("/start-reader", {})
    state = live.finished()
    assert (state["counts"]["lost"], state["counts"]["doubled"]) == (0, 0)
    assert state["counts"]["wrong_minute"] == 5  # the phones with no signal. Milestone 5


@pytest.mark.parametrize(
    ("pipeline", "lost", "doubled"), [("file-after", 0, 1), ("file-before", 1, 0)]
)
def test_a_crash_between_the_two_lines(live, pipeline, lost, doubled):
    live("/reset", {"pipeline": pipeline, "speed": FAST})
    live("/play", {})
    live.wait(lambda s: s["sent"] >= 100, "100 messages sent")
    assert live("/crash-reader", {})[0] == 200
    state = live.finished()
    assert state["crashes"] == 1 and state["starts"] == 2 and state["crashed_on"]
    assert (state["counts"]["lost"], state["counts"]["doubled"]) == (lost, doubled)
    assert state["counted"] == 1561 + doubled - lost


def test_pause_stops_the_clock(live):
    live("/reset", {"speed": 600})
    live("/play", {})
    live.wait(lambda s: s["sent"] > 0, "a message sent")
    paused = live("/pause", {})[1]
    assert paused["playing"] is False
    time.sleep(0.1)
    assert live("/state")[1]["clock"] == paused["clock"]


def test_nonsense_is_refused_with_a_plain_message(live):
    for path, body in [
        ("/reset", {"pipeline": "kafka"}),
        ("/reset", {"speed": "fast"}),
        ("/play", {"speed": 0}),
        ("/play", {"speed": 10**9}),
        ("/start-reader", {}),  # it is already running
    ]:
        status, answer = live(path, body)
        assert status == 400 and answer["error"], path
    assert live("/play", raw=b"not json")[0] == 400
    live("/reset", {"pipeline": "direct"})
    assert live("/crash-reader", {})[0] == 400  # this reader saves no place
    live("/stop-reader", {})
    assert live("/stop-reader", {})[0] == 400
    assert live("/no-such-button", {})[0] == 404 and live("/nothing")[0] == 404
