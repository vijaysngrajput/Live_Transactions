"""The shard of a key, and the bytes the engines will read."""

import io
import json

import pytest

from generator import play as stream
from marigold_pipeline import kinesis_tools
from marigold_pipeline.config import SHARDS
from marigold_pipeline.reader import check
from marigold_pipeline.sender import Sender


def test_shard_for_agrees_with_the_shard_the_emulator_put_each_record_in(where):
    sender = Sender(where)
    firsts = {}
    for m in stream.stream():
        firsts.setdefault(m.wallet_id, m)  # one message of every wallet
    for m in firsts.values():
        sender.send(m)
    sender.flush()
    assert len(firsts) == len(sender.shard_of) > 100
    for m in firsts.values():
        assert sender.shard_of[m.transaction_id] == kinesis_tools.shard_for(where, m.wallet_id)
    assert len(set(sender.shard_of.values())) == SHARDS  # the wallets are spread over every shard


def test_one_wallet_stays_in_one_shard_and_in_order(where):
    sender = Sender(where)
    for m in stream.stream():
        sender.send(m)
    sender.flush()
    by_wallet: dict[str, set] = {}
    for m in stream.stream():
        by_wallet.setdefault(m.wallet_id, set()).add(sender.shard_of[m.transaction_id])
    assert all(len(shards) == 1 for shards in by_wallet.values())
    w = stream.stream()[0].wallet_id
    sequences = [int(sender.sequence_of[m.transaction_id]) for m in stream.stream() if m.wallet_id == w and m.extra != "resend"]
    assert sequences == sorted(sequences)  # compared as numbers: the emulator's are short


def _registry_is_up() -> bool:
    from marigold_pipeline import registry

    return registry.is_up()


def test_an_avro_record_decodes_as_milestone_5_decodes_it(where):
    """Milestone 5's job: the first byte must be 0, then 4 bytes of schema id, then Avro read with schema version 2."""
    if not _registry_is_up():
        pytest.skip("the schema registry is not running: docker compose --profile m5 up -d")
    from fastavro import parse_schema, schemaless_reader

    from marigold_pipeline import registry, schemas

    message = stream.stream()[0]
    sender = Sender(where, fmt="avro")
    sender.send(message)
    sender.flush()
    shard = sender.shard_of[message.transaction_id]
    iterator = kinesis_tools.kinesis().get_shard_iterator(StreamName=where.stream, ShardId=shard, ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
    [record] = kinesis_tools.kinesis().get_records(ShardIterator=iterator)["Records"]
    value = record["Data"]
    assert value[0] == 0  # header_ok in milestone 5's job
    schema_id = int.from_bytes(value[1:5], "big")
    fetched = json.loads(registry.client().get_schema(schema_id).schema_str)  # what milestone 6's Decode fetches by id
    assert [f["name"] for f in fetched["fields"]] == [f["name"] for f in schemas.V2["fields"]]
    event = schemaless_reader(io.BytesIO(value[5:]), parse_schema(schemas.V2), None)  # from_avro(substring(value, 6), schemas.text(2))
    sent = json.loads(message.text)
    assert {k: v for k, v in event.items() if k != "channel"} == sent and event["channel"] == "unknown"
    assert record["PartitionKey"] == message.wallet_id


@pytest.mark.needs_nothing
def test_a_hash_key_is_a_fraction_of_the_whole_range():
    assert kinesis_tools.fraction("0") == 0.0
    assert kinesis_tools.fraction(str(2**128 - 1)) == pytest.approx(1.0)
    assert 0 <= kinesis_tools.hash_key("W001") < 2**128


@pytest.mark.needs_nothing
def test_the_check_is_milestone_3_s():
    good = stream.stream()[0].text.encode()
    assert check(good)[2] == ""
    assert check(good[:58])[2] == "not valid JSON"
