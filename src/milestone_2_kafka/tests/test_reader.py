"""The reader: it commits only what it counted. A tidy stop commits. A crash does not."""

import json

import pytest

from compare import tables
from generator import play as stream
from marigold_pipeline import kafka_tools
from marigold_pipeline.config import STORE, Space
from marigold_pipeline.reader import BadMessage, KafkaReader, ReaderCrashed
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import make_tables


def send(where, count=120, extras=("resend",)):
    sender = Sender(where)
    for message in stream.stream(extras)[:count]:
        sender.send(message)
    sender.flush()
    return sender


def counted(where) -> int:
    return sum(w["transactions"] for w in tables.read_postgres(STORE, where.schema)["wallet_balance"].values())


def test_a_reader_counts_everything_in_its_partitions_and_commits_on_a_tidy_stop(where):
    send(where)
    reader = KafkaReader(where, partitions=(0, 1, 2))
    assert reader.read_new() == 120 and reader.caught_up()
    reader.close()
    assert counted(where) == 120
    assert sum(row["lag"] for row in kafka_tools.lag(where)) == 0


def test_lag_is_what_the_group_has_not_committed_yet(where):
    send(where)
    assert sum(row["lag"] for row in kafka_tools.lag(where)) == 120  # nobody has read anything
    reader = KafkaReader(where, partitions=(0, 1, 2), commit_every=50)
    reader.read_new()
    assert sum(row["lag"] for row in kafka_tools.lag(where)) == 20  # 100 committed, 20 counted and not committed
    reader.close(commit=False)


def test_a_crash_reads_again_from_the_last_commit(where):
    sender = send(where)
    victim = [t for t, p in sender.partition_of.items() if p == 0][5]  # the sixth message of partition 0

    def between(event):
        if event["transaction_id"] == victim:
            raise ReaderCrashed(victim)

    first = KafkaReader(where, partitions=(0,), commit_every=1000, between=between)
    with pytest.raises(ReaderCrashed):
        first.read_new()
    before = counted(where)
    first.close(commit=False)
    again = KafkaReader(where, partitions=(0,), commit_every=1000)
    again.read_new()
    again.close()
    in_partition = sum(1 for p in sender.partition_of.values() if p == 0)
    assert counted(where) == before + in_partition  # nothing was committed, so all of it is read again
    assert before == 6


def test_a_second_group_reads_the_same_log_from_the_start(where):
    send(where)
    KafkaReader(where, partitions=(0, 1, 2)).close()
    risk = Space(where.name + "_risk")  # the risk team: another group, another schema, the same topic
    make_tables(STORE, risk.schema, empty=True)
    reader = KafkaReader(Space(where.name), partitions=(0, 1, 2), settings={"group.id": "risk." + where.name})
    assert reader.read_new() == 120  # the first group read it all already. This one starts at the beginning
    reader.close()
    kafka_tools.forget_group("risk." + where.name)


def test_a_message_that_is_not_json_stops_the_reader(where):
    sender = Sender(where)
    cut = [m for m in stream.stream(("broken",)) if m.extra == "broken"][0]
    sender.send(stream.stream()[0])
    sender.send(cut)
    sender.flush()
    reader = KafkaReader(where, partitions=(0, 1, 2))
    with pytest.raises(BadMessage, match="not valid JSON"):
        reader.read_new()
    reader.close(commit=False)
    with pytest.raises(ValueError):
        json.loads(cut.text)
