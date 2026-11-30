"""The nightly batch total: a second, slower path that adds the whole day up again from the log.

    uv run python -m marigold_pipeline.batch_total            the space m7
    uv run python -m marigold_pipeline.batch_total m7_lab

It reads every message of the topic from the beginning, decodes it with its schema, holds it
against the same contract, counts a wrong clock at the time it was sent, drops a repeated id, and
adds up the two tables by event time. It shares only the data contract (schemas.py) with the stream's job: its adding-up is its own, so a bug in the job's counting is not a bug here. Held against the answer key, and against what the stream wrote.

This is the second path of a Lambda architecture. The stream is fresh; the batch is slow and
simple. When the two disagree, one of them is wrong, and someone is told.
"""

import sys
import time

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from compare import tables
from compare.compare import compare
from marigold_pipeline import kafka_tools, registry, schemas
from marigold_pipeline.config import CLOCK_TOLERANCE_SECONDS, KAFKA, STORE, Space, space


def _ms(text: str) -> int:
    from datetime import datetime, timezone

    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp() * 1000)


def read_all(where: Space) -> list[dict]:
    """Every message of the topic, from the first, decoded. A message with no schema is skipped."""
    reader = Consumer(
        {"bootstrap.servers": KAFKA, "group.id": f"batch.{where.name}", "enable.auto.commit": False}
    )
    decode = AvroDeserializer(registry.client())
    found = []
    try:
        partitions = sorted(
            kafka_tools.admin().list_topics(where.topic, timeout=10).topics[where.topic].partitions
        )
        ends = {
            p: reader.get_watermark_offsets(
                TopicPartition(where.topic, p), timeout=10, cached=False
            )[1]
            for p in partitions
        }
        reader.assign([TopicPartition(where.topic, p, 0) for p in partitions])
        done = {p: ends[p] == 0 for p in partitions}
        while not all(done.values()):
            record = reader.poll(5)
            if record is None:
                break
            if record.error():
                continue
            if record.offset() >= ends[record.partition()] - 1:
                done[record.partition()] = True
            value = record.value()
            if not value or value[0] != 0:
                continue
            try:
                found.append(decode(value, SerializationContext(where.topic, MessageField.VALUE)))
            except Exception:  # noqa: BLE001 - no known schema: the stream sets it aside too
                continue
    finally:
        reader.close()
    return found


def add_up(events: list[dict]) -> dict:
    """The two tables, by event time, from every message: the same rules as the stream, written again here."""
    minutes: dict = {}
    wallets: dict = {}
    seen = set()
    for e in sorted(events, key=lambda e: e["sent_time"]):
        if schemas.broken_rule(e) or e["transaction_id"] in seen:
            continue
        seen.add(e["transaction_id"])
        happened = (
            e["event_time"]
            if _ms(e["event_time"]) <= _ms(e["sent_time"]) + CLOCK_TOLERANCE_SECONDS * 1000
            else e["sent_time"]
        )
        cents = int(e["amount"].replace(".", ""))
        if e["kind"] == "payment":
            row = minutes.setdefault(
                (happened[:16], e["merchant_category"]), {"payments": 0, "amount_cents": 0}
            )
            row["payments"] += 1
            row["amount_cents"] += cents
        wallet = wallets.setdefault(e["wallet_id"], {"balance_cents": 0, "transactions": 0})
        wallet["balance_cents"] += -cents if e["kind"] == "payment" else cents
        wallet["transactions"] += 1
    return {"money_per_minute": minutes, "wallet_balance": wallets}


def run(where: Space) -> dict:
    began = time.monotonic()
    made = add_up(read_all(where))
    seconds = round(time.monotonic() - began, 1)
    against_key = compare(made)
    stream = tables.read_postgres(STORE, where.schema)
    wallets_differ = sorted(
        w
        for w in set(made["wallet_balance"]) | set(stream["wallet_balance"])
        if made["wallet_balance"].get(w) != stream["wallet_balance"].get(w)
    )
    minutes_differ = sorted(
        k
        for k in set(made["money_per_minute"]) | set(stream["money_per_minute"])
        if made["money_per_minute"].get(k) != stream["money_per_minute"].get(k)
    )
    return {
        "seconds": seconds,
        "against_key": against_key,
        "wallets_differ_from_stream": wallets_differ,
        "minutes_differ_from_stream": minutes_differ,
    }


def main(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    where = space(args[0] if args else None)
    found = run(where)
    key = found["against_key"]
    print(f"batch total of {where.topic}: {found['seconds']} s")
    print(
        f"  against the answer key: lost {key['lost']}, counted twice {key['doubled']}, wrong minute {key['wrong_minute']}, equal: {key['equal']}"
    )
    print(
        f"  against the stream: {len(found['wallets_differ_from_stream'])} wallets and {len(found['minutes_differ_from_stream'])} minutes differ"
    )
    return 0 if key["equal"] and not found["wallets_differ_from_stream"] else 1


if __name__ == "__main__":
    sys.exit(main())
