"""The monitor: what the person on call needs to see, every two seconds, written where the health board reads it.

    lag             messages in Kafka the job has not committed yet (Flink commits at each checkpoint)
    fresh_seconds   seconds since the job last set a minute, on the computer's clock, while messages wait in
                    Kafka; 0 when none wait, as the board then holds everything sent
    behind_seconds  the newest message sent, less the newest message the job has written, in the stream's
                    own time: how far behind the job is. A quiet minute stops both, so it stays quiet
    set_aside       messages in the dead-letter queue
    late            late payments the job kept

The health board in Grafana draws them. Its two alerts fire when the job is behind by more than a
minute of the stream, and when the newest number is more than ten seconds old while messages wait.
"""

import threading
import time

import psycopg
from confluent_kafka import Consumer, TopicPartition

from marigold_pipeline import kafka_tools
from marigold_pipeline.config import STORE, Space

EVERY_SECONDS = 2.0
SHARED = """
CREATE TABLE IF NOT EXISTS public.health (
    space TEXT NOT NULL, at_ms BIGINT NOT NULL, lag INTEGER NOT NULL, fresh_seconds DOUBLE PRECISION,
    behind_seconds DOUBLE PRECISION, set_aside INTEGER NOT NULL, late INTEGER NOT NULL,
    PRIMARY KEY (space, at_ms)
)
"""


def _looker() -> Consumer:
    return Consumer(
        {"bootstrap.servers": kafka_tools.KAFKA, "group.id": "monitor", "enable.auto.commit": False}
    )


def newest_sent(space: Space) -> int | None:
    """The newest message in the topic, by the time it was sent: each message's Kafka timestamp."""
    looker = _looker()
    try:
        found = kafka_tools.admin().list_topics(space.topic, timeout=10).topics[space.topic]
        newest = None
        for p in found.partitions:
            _, high = looker.get_watermark_offsets(
                TopicPartition(space.topic, p), timeout=5, cached=False
            )
            if high:
                looker.assign([TopicPartition(space.topic, p, high - 1)])
                record = looker.poll(5)
                if record is not None and not record.error():
                    newest = max(newest or 0, record.timestamp()[1])
        return newest
    finally:
        looker.close()


def dead_letters(space: Space) -> int:
    found = kafka_tools.admin().list_topics(space.dlq, timeout=10).topics.get(space.dlq)
    if found is None:
        return 0
    looker = _looker()
    try:
        return sum(
            looker.get_watermark_offsets(TopicPartition(space.dlq, p), timeout=5, cached=False)[1]
            for p in found.partitions
        )
    finally:
        looker.close()


def sample(space: Space) -> dict:
    lag = sum(row["lag"] for row in kafka_tools.lag(space))
    with psycopg.connect(STORE) as db:
        newest, written = db.execute(
            f'SELECT max(updated_at_ms), max(newest_sent_ms) FROM "{space.schema}".money_per_minute'
        ).fetchone()
        late = db.execute(f'SELECT count(*) FROM "{space.schema}".late_events').fetchone()[0]
    now = int(time.time() * 1000)
    sent = newest_sent(space)
    return {
        "at_ms": now,
        "lag": lag,
        "fresh_seconds": ((now - newest) / 1000 if lag else 0.0) if newest else None,
        "behind_seconds": max(0.0, (sent - written) / 1000) if sent and written else None,
        "set_aside": dead_letters(space),
        "late": late,
    }


def write(space: Space, row: dict) -> None:
    """The space's own health table, and one shared table that the alert rule reads for every space."""
    values = (
        row["at_ms"],
        row["lag"],
        row["fresh_seconds"],
        row["behind_seconds"],
        row["set_aside"],
        row["late"],
    )
    with psycopg.connect(STORE, autocommit=True) as db:
        db.execute(SHARED)
        db.execute(
            "INSERT INTO public.health (space, at_ms, lag, fresh_seconds, behind_seconds, set_aside, late) VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (space.name, *values),
        )
        db.execute(
            f'INSERT INTO "{space.schema}".health (at_ms, lag, fresh_seconds, behind_seconds, set_aside, late) VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING',
            values,
        )


class Watch:
    """Sample every two seconds in the background, write each sample, and keep it for the run's report."""

    def __init__(self, space: Space, into: list):
        self.space, self.into, self.began = space, into, time.monotonic()
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> "Watch":
        self.thread.start()
        return self

    def _loop(self) -> None:
        while not self.stopping.is_set():
            try:
                row = sample(self.space)
                write(self.space, row)
                self.into.append(
                    (
                        round(time.monotonic() - self.began, 1),
                        row["lag"],
                        row["fresh_seconds"],
                        row["behind_seconds"],
                    )
                )
            except Exception:  # noqa: BLE001 - a missed sample is not a reason to stop the run
                pass
            self.stopping.wait(EVERY_SECONDS)

    def stop(self) -> None:
        self.stopping.set()
        self.thread.join(timeout=10)


def main() -> int:
    """Run the monitor on your own space until Ctrl+C: uv run python -m marigold_pipeline.monitor [space]"""
    import sys

    from marigold_pipeline.config import space

    where = space(sys.argv[1] if len(sys.argv) > 1 else None)
    print(
        f"Watching {where.name} every {EVERY_SECONDS:g} s. The health board: http://localhost:3050"
    )
    try:
        while True:
            row = sample(where)
            write(where, row)
            print(
                f"lag {row['lag']:>6}   behind {row['behind_seconds']} s   set aside {row['set_aside']}   late {row['late']}"
            )
            time.sleep(EVERY_SECONDS)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
