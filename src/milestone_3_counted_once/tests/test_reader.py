"""The reader: a message that can never be counted is set aside; a store that does not answer is tried again."""

import json

import psycopg
import pytest

from marigold_pipeline import kafka_tools
from marigold_pipeline.reader import KafkaReader, StoreDown, check
from tests.conftest import message


@pytest.mark.needs_nothing
@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ('{"transaction_id": "W099-0005", "wallet_id": "W0', "not valid JSON"),
        (json.dumps({**message(), "amount": ""}), "missing field: amount"),
        (json.dumps({**message(), "amount": "12,40"}), "bad amount"),
        (json.dumps({**message(), "kind": "gift"}), "unknown kind"),
    ],
)
def test_a_message_that_can_never_be_counted_says_why(text, reason):
    assert check(text.encode())[2] == reason


@pytest.mark.needs_nothing
def test_a_good_message_passes():
    event, cents, reason = check(json.dumps(message()).encode())
    assert reason == "" and cents == 1840 and event["wallet_id"] == "W001"


def produce(where, *texts: str) -> None:
    from confluent_kafka import Producer

    from marigold_pipeline.config import KAFKA

    producer = Producer({"bootstrap.servers": KAFKA})
    for text in texts:
        producer.produce(where.topic, text.encode(), key=b"W001")
    producer.flush(10)


def test_a_broken_message_is_set_aside_and_the_next_one_is_counted(where):
    produce(where, '{"transaction_id": "W001-0001", "wal', json.dumps(message("W001-0002")))
    reader = KafkaReader(where, partitions=(0, 1, 2))
    assert reader.read_new() == 2
    reader.close()
    assert reader.set_aside == 1
    found = kafka_tools.dead_letters(where)
    assert len(found) == 1 and found[0]["reason"] == "not valid JSON" and found[0]["value"].startswith('{"transaction_id"')


def test_a_store_that_never_answers_is_given_up_with_a_reason(where, monkeypatch):
    produce(where, json.dumps(message()))
    reader = KafkaReader(where, partitions=(0, 1, 2), give_up_after=1.0)
    tries = []

    def down(*args):
        tries.append(1)
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(reader.store, "count", down)
    monkeypatch.setattr(reader.store, "reconnect", lambda: None)
    with pytest.raises(StoreDown, match="did not answer"):
        reader.read_new()
    reader.close(commit=False)
    assert len(tries) >= 3  # waited and tried again before giving up


def test_a_store_that_comes_back_is_counted_once(where, monkeypatch):
    produce(where, json.dumps(message()))
    reader = KafkaReader(where, partitions=(0, 1, 2))
    real, fails = reader.store.count, [2]

    def blinking(event, cents):
        if fails[0]:
            fails[0] -= 1
            raise psycopg.OperationalError("the store blinked")
        return real(event, cents)

    monkeypatch.setattr(reader.store, "count", blinking)
    assert reader.read_new() == 1
    reader.close()
    assert reader.retries == 2

