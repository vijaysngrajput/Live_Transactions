"""Talk to the Flink cluster from your computer: start the job, watch it, stop it with a savepoint.

The job itself runs inside the cluster (job.py). This file only asks the cluster to do things,
the way a person would from the Flink screen at http://localhost:8081, or with the `flink`
command inside the JobManager's container.
"""

import json
import re
import subprocess
import time
import urllib.request

from marigold_pipeline.config import FLINK, JOBMANAGER, Space

# Python operators hand records to Python in small bundles. Small bundles: fresher numbers.
SETTINGS = {
    "python.fn-execution.bundle.size": "1",
    "python.fn-execution.bundle.time": "5",
    "restart-strategy.type": "fixed-delay",
    "restart-strategy.fixed-delay.attempts": "100",
    "restart-strategy.fixed-delay.delay": "2 s",
}


def _call(path: str, method: str = "GET", body: dict | None = None) -> dict:
    request = urllib.request.Request(FLINK + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Content-Type": "application/json"})  # fmt: skip
    with urllib.request.urlopen(request, timeout=20) as answer:
        text = answer.read()
    return json.loads(text) if text else {}


def is_up() -> bool:
    try:
        return _call("/overview").get("slots-total", 0) >= 3
    except Exception:  # noqa: BLE001
        return False


def start(space: Space, *options: str, savepoint: str | None = None) -> str:
    """Start the job for a space. Returns its job id, once every task is running."""
    settings = {
        **SETTINGS,
        "execution.checkpointing.dir": space.checkpoints(),
        "execution.checkpointing.savepoint-dir": space.checkpoints() + "/savepoints",
    }
    command = [
        "docker",
        "exec",
        JOBMANAGER,
        "flink",
        "run",
        "-d",
        *(f"-D{k}={v}" for k, v in settings.items()),
    ]
    if savepoint:
        command += ["-s", savepoint]
    command += [
        "-py",
        "/opt/marigold_live/marigold_pipeline/job.py",
        "-pyfs",
        "/opt/marigold_live",
        "--space",
        space.name,
        *options,
    ]
    done = subprocess.run(command, capture_output=True, text=True, timeout=300)
    found = re.search(r"JobID ([0-9a-f]{32})", done.stdout + done.stderr)
    if not found:
        raise RuntimeError("Flink did not start the job:\n" + (done.stdout + done.stderr)[-3000:])
    job = found.group(1)
    wait_running(job)
    return job


def wait_running(job: str, seconds: float = 180) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        found = _call(f"/jobs/{job}")
        if found["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in found["vertices"]):
            return
        if found["state"] in ("FAILED", "CANCELED", "FINISHED"):
            raise RuntimeError(
                f"The job is {found['state']}: "
                + json.dumps(_call(f"/jobs/{job}/exceptions"))[:2000]
            )
        time.sleep(0.5)
    raise TimeoutError("The job's tasks did not all start within three minutes.")


def running(prefix: str = "marigold") -> list[dict]:
    return [
        j
        for j in _call("/jobs/overview")["jobs"]
        if j["state"] == "RUNNING" and j["name"].startswith(prefix)
    ]


def cancel(job: str) -> None:
    _call(f"/jobs/{job}?mode=cancel", method="PATCH")
    _until(job, ("CANCELED", "FAILED", "FINISHED"))


def cancel_all(prefix: str = "marigold") -> None:
    for job in running(prefix):
        cancel(job["jid"])


def stop_with_savepoint(job: str, space: Space) -> str:
    """Stop the job, and take a savepoint as it stops. Returns where the savepoint is."""
    trigger = _call(
        f"/jobs/{job}/stop",
        method="POST",
        body={"targetDirectory": space.checkpoints() + "/savepoints", "drain": False},
    )["request-id"]
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        found = _call(f"/jobs/{job}/savepoints/{trigger}")
        if found["status"]["id"] == "COMPLETED":
            if "failure-cause" in found.get("operation", {}):
                raise RuntimeError(
                    "The savepoint failed: " + str(found["operation"]["failure-cause"])[:1500]
                )
            _until(job, ("FINISHED", "CANCELED"))
            return found["operation"]["location"]
        time.sleep(0.5)
    raise TimeoutError("The savepoint did not complete within two minutes.")


def _until(job: str, states: tuple, seconds: float = 120) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if _call(f"/jobs/{job}")["state"] in states:
            return
        time.sleep(0.5)


def checkpoints(job: str) -> dict:
    """How many checkpoints the job completed, failed, and restored from."""
    found = _call(f"/jobs/{job}/checkpoints")
    counts = found.get("counts", {})
    latest = (found.get("latest") or {}).get("completed") or {}
    return {"completed": counts.get("completed", 0), "failed": counts.get("failed", 0), "restored": counts.get("restored", 0),
            "latest_kb": round((latest.get("state_size") or latest.get("checkpointed_size") or 0) / 1000), "latest_path": latest.get("external_path"),
            "restored_from": ((found.get("latest") or {}).get("restored") or {}).get("external_path")}  # fmt: skip


def restarts(job: str) -> int:
    """How many times the job was restarted after a failure: Flink's own count."""
    for vertex in _call(f"/jobs/{job}")["vertices"][:1]:
        metrics = _call(f"/jobs/{job}/vertices/{vertex['id']}/metrics?get=numRestarts") or []
        if metrics:
            return int(float(metrics[0]["value"]))
    found = _call(f"/jobs/{job}/metrics?get=numRestarts") or []
    return int(float(found[0]["value"])) if found else 0


def watermarks(job: str) -> dict[str, str]:
    """The watermark each operator has now, as Flink shows it on its screen."""
    found = {}
    for vertex in _call(f"/jobs/{job}")["vertices"]:
        marks = _call(f"/jobs/{job}/vertices/{vertex['id']}/watermarks") or []
        values = [int(float(m["value"])) for m in marks if m.get("value") not in (None, "")]
        found[vertex["name"]] = min(values) if values else None
    return found


def records_per_copy(job: str, operator: str, expected: int | None) -> dict[int, int]:
    """How many records each parallel copy of an operator has taken in: the Flink screen's subtask view.

    Flink's screen refreshes its numbers every few seconds, one subtask at a time: ask until every copy
    has answered and they add up to the `expected` records (None, after a restart, which counts afresh:
    until two answers in a row agree), or give up after a minute and say so."""
    vertex = next(
        (v for v in _call(f"/jobs/{job}")["vertices"] if v["name"].startswith(operator)), None
    )
    if vertex is None:
        return {}
    found: dict[int, int | None] = {}
    for _ in range(30):
        before, found = found, {}
        for i in range(vertex["parallelism"]):
            metrics = (
                _call(f"/jobs/{job}/vertices/{vertex['id']}/subtasks/{i}/metrics?get=numRecordsIn")
                or []
            )
            found[i] = int(float(metrics[0]["value"])) if metrics else None
        whole = None not in found.values()
        if whole and (sum(found.values()) == expected if expected is not None else found == before):
            return found
        time.sleep(2)
    raise RuntimeError(f"{operator}: the copies reported {found}, not {expected} records in all")
