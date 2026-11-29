"""The reader reads by the schema id, checks the contract, and sets aside what it cannot count."""

import json

from marigold_pipeline import kafka_tools
from marigold_pipeline.reader import KafkaReader
from marigold_pipeline.sender import Sender
from tests.conftest import message


def send(where, texts, version=1):
    sender = Sender(where, version=version)
    from generator.play import Sent
    from datetime import datetime

    for n, text in enumerate(texts):
        sender.send(Sent(datetime(2026, 11, 27, 12, 0, n), "W001", f"W001-{n:04d}", text, "payment"))
    sender.flush()


def read(where, **more):
    reader = KafkaReader(where, partitions=(0, 1, 2), **more)
    reader.read_new()
    reader.close()
    return reader


def test_a_message_with_no_schema_and_one_against_the_contract_are_set_aside(where):
    send(where, ['{"transaction_id": "W001-0001", "wal', json.dumps({**message("W001-0002"), "amount": "1840"}), json.dumps(message("W001-0003"))])
    reader = read(where)
    assert reader.set_aside == 2
    reasons = sorted(m["reason"] for m in kafka_tools.dead_letters(where))
    assert reasons == ["contract: amount must be dollars with two places, such as 18.40", "no known schema"]


def test_an_old_reader_reads_a_new_message(where):
    send(where, [json.dumps({**message("W001-0001"), "channel": "app"})], version=1)
    seen = []
    Sender(where, version=2)  # the release of 12:30
    send(where, [json.dumps({**message("W001-0002"), "channel": "app"})], version=2)
    reader = read(where, reader_version=1, watch=lambda what, **d: seen.append((what, d.get("event", {}))))
    counted = [e for w, e in seen if w == "counted"]
    assert len(counted) == 2 and all("channel" not in e for e in counted)


def test_a_new_reader_reads_an_old_message_with_the_default(where):
    send(where, [json.dumps(message("W001-0001"))], version=1)
    Sender(where, version=2)
    seen = []
    read(where, reader_version=2, watch=lambda what, **d: seen.append(d.get("event", {})) if what == "counted" else None)
    assert seen[0]["channel"] == "unknown"


def test_a_good_message_is_never_set_aside_because_the_registry_is_down(where, monkeypatch):
    import pytest

    from marigold_pipeline import reader as module

    decoder = module.Decoder(where)
    monkeypatch.setattr(decoder, "avro", lambda value, context: (_ for _ in ()).throw(ConnectionError("no answer")))
    monkeypatch.setattr(module.registry, "is_up", lambda: False)
    with pytest.raises(module.RegistryDown):
        decoder.check(b"\x00\x00\x00\x00\x07rest")
