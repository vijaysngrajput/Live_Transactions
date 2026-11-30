"""Talk to the Flink cluster from your computer: start the Kinesis job, watch it, stop it.

Milestone 6's flink.py, with two changes: the job is flink_job.py in this folder, mounted into
the cluster at /opt/kinesis_swap, and the job adds the Kinesis connector jar itself
(env.add_jars), so the cluster's image is not rebuilt for it. The job's settings are here too,
not in flink_job.py: that file needs PyFlink, which only the cluster has.
"""

import json
import os
import re
import subprocess
import time
import urllib.request

from marigold_pipeline.config import KINESIS_IN_DOCKER, SHARDS, Space

FLINK = os.environ.get("MARIGOLD_FLINK", "http://localhost:8081")  # the Flink screen, and its REST API
JOBMANAGER = "marigold-flink-jm"  # the container a job is started from
BUCKET = "marigold-checkpoints"
JAR = "file:///opt/kinesis_swap/jars/flink-sql-connector-aws-kinesis-streams-6.0.1-2.0.jar"

# As in milestone 6's config.py.
CHECKPOINT_SECONDS = 5  # a checkpoint of the state and of the place in each shard, this often
PARALLELISM = SHARDS  # copies of each operator: three source tasks for three shards
WATERMARK_MINUTES = 5  # how long the job waits for a late event before it calls it late, in the event's own time
CLOCK_TOLERANCE_SECONDS = 60  # a phone cannot send something before it happens. More than this ahead, its clock is wrong
ALLOWED_LATENESS_HOURS = 2  # how long a key's state is kept, so a late event still finds its minute
IDLE_MINUTES = 5  # a source task with nothing for this long, in the stream's own time, no longer holds the watermark back
HOLD_SECONDS = 5  # a payment that would take its wallet below zero waits this long for a top-up

# The same places, as the job sees them from inside the cluster.
IN_CLUSTER = {
    "kinesis": KINESIS_IN_DOCKER,
    "store": "postgresql://marigold:marigold@store:5432/marigold",
    "registry": "http://schema-registry:8081",
}

# Python operators hand records to Python in small bundles. Small bundles: fresher numbers.
SETTINGS = {
    "python.fn-execution.bundle.size": "1",
    "python.fn-execution.bundle.time": "5",
    "restart-strategy.type": "fixed-delay",
    "restart-strategy.fixed-delay.attempts": "100",
    "restart-strategy.fixed-delay.delay": "2 s",
}


def checkpoints_dir(space: Space) -> str:
    """Where the job keeps its checkpoints: in the object store, as Flink names S3."""
    return f"s3://{BUCKET}/{space.name}/flink"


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


def start(space: Space, *options: str) -> str:
    """Start the job for a space. Returns its job id, once every task is running."""
    settings = {**SETTINGS, "execution.checkpointing.dir": checkpoints_dir(space)}
    command = ["docker", "exec", JOBMANAGER, "flink", "run", "-d", *(f"-D{k}={v}" for k, v in settings.items())]
    command += ["-py", "/opt/kinesis_swap/marigold_pipeline/flink_job.py", "-pyfs", "/opt/kinesis_swap"]
    command += ["--space", space.name, *options]
    done = subprocess.run(command, capture_output=True, text=True, timeout=300)
    found = re.search(r"JobID ([0-9a-f]{32})", done.stdout + done.stderr)
    if not found:
        raise RuntimeError("Flink did not start the job:\n" + (done.stdout + done.stderr)[-3000:])
    job = found.group(1)
    try:
        wait_running(job)
    except Exception:
        cancel(job)  # submitted, but never running: do not leave it in the cluster
        raise
    return job


def wait_running(job: str, seconds: float = 180) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        found = _call(f"/jobs/{job}")
        if found["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in found["vertices"]):
            return
        if found["state"] in ("FAILED", "CANCELED", "FINISHED"):
            raise RuntimeError(f"The job is {found['state']}: " + json.dumps(_call(f"/jobs/{job}/exceptions"))[:2000])
        time.sleep(0.5)
    raise TimeoutError("The job's tasks did not all start within three minutes.")


def running(prefix: str = "marigold") -> list[dict]:
    return [j for j in _call("/jobs/overview")["jobs"] if j["state"] == "RUNNING" and j["name"].startswith(prefix)]


def cancel(job: str) -> None:
    _call(f"/jobs/{job}?mode=cancel", method="PATCH")
    _until(job, ("CANCELED", "FAILED", "FINISHED"))


def cancel_all(prefix: str = "marigold") -> None:
    for job in running(prefix):
        cancel(job["jid"])


def _until(job: str, states: tuple, seconds: float = 120) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if _call(f"/jobs/{job}")["state"] in states:
            return
        time.sleep(0.5)


def checkpoints(job: str) -> dict:
    """How many checkpoints the job completed and failed."""
    counts = _call(f"/jobs/{job}/checkpoints").get("counts", {})
    return {"completed": counts.get("completed", 0), "failed": counts.get("failed", 0)}


def restarts(job: str) -> int:
    """How many times the job was restarted after a failure: Flink's own count."""
    found = _call(f"/jobs/{job}/metrics?get=numRestarts") or []
    return int(float(found[0]["value"])) if found else 0


def failure(job: str) -> str:
    """The last exception of a job, short: for the note when a run goes wrong."""
    found = _call(f"/jobs/{job}/exceptions")
    root = (found.get("exceptionHistory", {}).get("entries") or [{}])[0].get("stacktrace") or found.get("root-exception") or ""
    return root[:1500]
