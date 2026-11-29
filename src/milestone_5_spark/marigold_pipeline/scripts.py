"""The two programs that run on your computer's clock: the Spark job, and the sender.

uv run python -m marigold_pipeline run                  the job, a batch every two seconds, until Ctrl+C
uv run python -m marigold_pipeline send --speed 60      the phones, sixty times faster than real
"""

import time

from generator import play as stream
from generator.play import Sent
from marigold_pipeline import kafka_tools, objectstore
from marigold_pipeline.config import STORE, TRIGGER
from marigold_pipeline.store import make_tables


def run_job(where) -> int:
    """The job on your computer's clock, until Ctrl+C."""
    from marigold_pipeline.job import Job

    make_tables(STORE, where.schema)
    objectstore.ensure_bucket()
    if not kafka_tools.topic_exists(where.topic):
        kafka_tools.make_topic(where.topic)
        kafka_tools.make_topic(where.dlq, 1)
    print(f"Starting Spark. The job reads {where.topic}, a batch every {TRIGGER}. Ctrl+C to stop.")
    job = Job(where, trigger=TRIGGER).start()
    seen = -1
    try:
        while True:
            progress = job.queries[0].lastProgress
            if progress and progress["batchId"] != seen and progress["numInputRows"]:
                seen = progress["batchId"]
                print(
                    f"batch {seen}: {progress['numInputRows']} messages in {progress['durationMs'].get('triggerExecution', 0)} ms, watermark {progress['eventTime'].get('watermark', '-')[11:19]}"
                )
            if any(not q.isActive for q in job.queries):
                print(
                    "A query stopped:", [str(q.exception()) for q in job.queries if q.exception()]
                )
                return 1
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("Stopping. The checkpoint keeps where the job was: start it again and it carries on.")
    finally:
        job.stop()
    return 0


def send(where, speed: float, start, end) -> None:
    from marigold_pipeline.sender import Sender

    if not kafka_tools.topic_exists(where.topic):
        kafka_tools.make_topic(where.topic)
    sender = Sender(where, version=2)
    began = time.monotonic()
    for t in stream.at_speed(speed, start, end):
        sender.send(Sent(t.sent_time, t.wallet_id, t.transaction_id, t.line(), t.kind))
    sender.flush()
    print(
        f"sender: {sender.sent} messages sent to {where.topic} in {time.monotonic() - began:.1f} seconds."
    )
