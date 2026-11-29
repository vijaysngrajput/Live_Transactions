"""Put a fixed message back. The dead-letter queue is read by a person, not by the pipeline.

    uv run python -m marigold_pipeline replay --list
    uv run python -m marigold_pipeline replay --fix fixed.json

A fixed message is sent to the main topic again, with its wallet as the key, like any other.
It is counted once, because the reader's id check decides, not the topic it came from. Send it
twice by mistake, and it is still counted once. The dead-letter queue is not emptied: it stays
the record of what went wrong.
"""

import json

from confluent_kafka import Producer

from marigold_pipeline import kafka_tools
from marigold_pipeline.config import KAFKA, Space
from marigold_pipeline.reader import check


def listing(space: Space) -> str:
    found = kafka_tools.dead_letters(space)
    if not found:
        return f"The dead-letter queue {space.dlq} is empty."
    lines = [f"{len(found)} message(s) in {space.dlq}:", ""]
    for n, m in enumerate(found, 1):
        lines.append(f"  {n}. {m.get('reason')}   from partition {m.get('partition')}, offset {m.get('offset')}, set aside at {m.get('set_aside_at')}")
        lines.append(f"     {m['value']}")
    return "\n".join(lines)


def send_fixed(space: Space, text: str) -> dict:
    """Send one fixed message to the main topic. Refused if it still could never be counted."""
    event, _, reason = check(text.encode())
    if reason:
        raise ValueError(f"still cannot be counted: {reason}")
    producer = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "partitioner": "murmur2_random"})
    producer.produce(space.topic, json.dumps(event).encode(), key=event["wallet_id"].encode())
    producer.flush(30)
    return event
