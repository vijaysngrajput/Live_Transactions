"""The real programs: three readers in a real consumer group, and a reader that leaves."""

import subprocess
import sys
import time

from compare import tables
from generator.planted import at
from marigold_pipeline import kafka_tools, measure, scripts
from marigold_pipeline.config import MILESTONE_DIR, STORE


def members(where) -> dict[str, list[int]]:
    client = kafka_tools.admin()
    group = client.describe_consumer_groups([where.group])[where.group].result(timeout=10)
    return {m.client_id: sorted(tp.partition for tp in m.assignment.topic_partitions) for m in group.members}


def test_three_real_readers_share_three_partitions_and_count_everything(where):
    team = measure._readers(where)
    try:
        shared = members(where)
        assert sorted(sum(shared.values(), [])) == [0, 1, 2] and all(len(p) == 1 for p in shared.values())
        sent = scripts.send(where, speed=5000.0, end=at(11, 45), quiet=True)["sent"]
        measure._wait_until_read(where, sent, seconds=30)
    finally:
        measure._stop(team)
    made = tables.read_postgres(STORE, where.schema)["wallet_balance"]
    assert sum(w["transactions"] for w in made.values()) == sent == 138
    assert sum(row["lag"] for row in kafka_tools.lag(where)) == 0  # a tidy stop commits


def test_when_a_reader_leaves_another_takes_its_partition(where):
    team = measure._readers(where)
    try:
        team[2].terminate()
        team[2].wait(timeout=20)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            shared = members(where)
            if len(shared) == 2 and sorted(sum(shared.values(), [])) == [0, 1, 2]:
                break
            time.sleep(0.5)
        assert len(shared) == 2 and sorted(sum(shared.values(), [])) == [0, 1, 2]
    finally:
        measure._stop(team)


def test_a_command_says_what_to_type_when_kafka_is_not_there():
    done = subprocess.run(
        [sys.executable, "-m", "marigold_pipeline", "lag"], cwd=MILESTONE_DIR, capture_output=True, text=True,
        env={"MARIGOLD_KAFKA": "localhost:1", "PATH": "/usr/bin:/bin"}, timeout=60,
    )  # fmt: skip
    assert done.returncode == 2 and "docker compose --profile m2 up -d" in done.stdout
