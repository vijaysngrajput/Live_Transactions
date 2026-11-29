"""Put a fixed message back. The dead-letter queue is read by a person, not by the pipeline.

    uv run python -m marigold_pipeline replay --list
    uv run python -m marigold_pipeline replay --fix fixed.json

As in milestone 3, with two changes. A fixed message is written in Avro, in the newest version
the registry holds. And it must keep the data contract, or it is refused before it is sent.

`fix_cents` is the fix for the app's release of 12:35, which sent cents in `amount`: 1840 becomes
18.40. A person writes such a fix once they know what went wrong. The pipeline never guesses it.
"""

import json

from confluent_kafka import Producer
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from marigold_pipeline import kafka_tools, registry, schemas
from marigold_pipeline.config import KAFKA, Space


def listing(space: Space) -> str:
    found = kafka_tools.dead_letters(space)
    if not found:
        return f"The dead-letter queue {space.dlq} is empty."
    reasons: dict[str, int] = {}
    for m in found:
        reasons[m.get("reason", "")] = reasons.get(m.get("reason", ""), 0) + 1
    lines = [f"{len(found)} message(s) in {space.dlq}:", ""]
    lines += [f"  {n:>4}  {reason}" for reason, n in sorted(reasons.items(), key=lambda kv: -kv[1])]
    return "\n".join(lines)


def fix_cents(event: dict) -> dict:
    """The fix for amounts sent in cents: "1840" becomes "18.40"."""
    cents = int(event["amount"])
    return {**event, "amount": f"{cents // 100}.{cents % 100:02d}"}


def send_fixed(space: Space, text: str) -> dict:
    """Send fixed messages (one JSON object, or a list) to the main topic. Refused if one still breaks the contract."""
    found = json.loads(text)
    events = found if isinstance(found, list) else [found]
    for event in events:
        reason = schemas.broken_rule(event)
        if reason:
            raise ValueError(f"still cannot be counted: {reason}")
    newest = max(registry.versions(space))
    serializer = AvroSerializer(registry.client(), schemas.text(newest), conf={"auto.register.schemas": False})
    context = SerializationContext(space.topic, MessageField.VALUE)
    producer = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "partitioner": "murmur2_random"})
    for event in events:
        producer.produce(space.topic, serializer(event, context), key=event["wallet_id"].encode())
    producer.flush(30)
    return events[0] if len(events) == 1 else {"sent": len(events)}
