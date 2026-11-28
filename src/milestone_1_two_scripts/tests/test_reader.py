"""The reader's two lines: count, and save the place. Their order decides what a crash costs."""

import json

import pytest

from compare import tables
from marigold_pipeline import log_file
from marigold_pipeline.reader import DirectReader, FileReader, ReaderCrashed
from tests.conftest import message

THREE = [
    message("W001-0001", "top_up", "50.00"),
    message("W001-0002", "payment", "18.40"),
    message("W001-0003", "payment", "3.75"),
]


def write(where, events=THREE):
    for event in events:
        log_file.append(where.events_file, json.dumps(event))


def counted(where) -> int:
    wallets = tables.read_sqlite(where.database)["wallet_balance"]
    return sum(w["transactions"] for w in wallets.values())


def crash_on(transaction_id):
    def between(event):
        if event["transaction_id"] == transaction_id:
            raise ReaderCrashed(transaction_id)

    return between


def test_the_direct_reader_counts_what_it_is_handed(where):
    reader = DirectReader(where)
    for event in THREE:
        reader.receive(json.dumps(event))
    assert counted(where) == 3


def test_the_file_reader_reads_only_what_is_new(where):
    write(where, THREE[:2])
    reader = FileReader(where)
    assert reader.read_new() == 2 and reader.read_new() == 0
    write(where, THREE[2:])
    assert reader.read_new() == 1 and counted(where) == 3 and reader.behind() == 0


def test_a_restarted_reader_carries_on_from_its_saved_place(where):
    write(where, THREE[:2])
    FileReader(where).read_new()
    write(where, THREE[2:])
    again = FileReader(where)
    assert again.place == log_file.read_place(where.place_file) > 0
    assert again.read_new() == 1 and counted(where) == 3


def test_with_no_saved_place_a_restart_counts_everything_again(where):
    write(where)
    FileReader(where, "never").read_new()
    assert not where.place_file.exists()
    FileReader(where, "never").read_new()
    assert counted(where) == 6


def test_count_then_save_a_crash_between_counts_the_transaction_twice(where):
    write(where)
    with pytest.raises(ReaderCrashed):
        FileReader(where, "after", between=crash_on("W001-0002")).read_new()
    assert counted(where) == 2  # the payment was counted. Its place was not saved
    FileReader(where, "after").read_new()
    assert counted(where) == 4  # so it is read again: at-least-once
    assert tables.read_sqlite(where.database)["wallet_balance"]["W001"]["balance_cents"] == 5000 - 2 * 1840 - 375


def test_save_then_count_a_crash_between_loses_the_transaction(where):
    write(where)
    with pytest.raises(ReaderCrashed):
        FileReader(where, "before", between=crash_on("W001-0002")).read_new()
    assert counted(where) == 1  # the place was saved. The payment was not counted
    FileReader(where, "before").read_new()
    assert counted(where) == 2  # and it is never read again: at-most-once
    assert tables.read_sqlite(where.database)["wallet_balance"]["W001"]["balance_cents"] == 5000 - 375


def test_no_crash_means_both_orders_give_the_same_tables(where, tmp_path):
    from marigold_pipeline.config import Paths

    other = Paths(tmp_path / "other")
    other.reset()
    write(where)
    write(other)
    FileReader(where, "after").read_new()
    FileReader(other, "before").read_new()
    assert tables.read_sqlite(where.database) == tables.read_sqlite(other.database)


def test_a_reader_is_told_how_to_save_its_place(where):
    with pytest.raises(ValueError):
        FileReader(where, "sometimes")
