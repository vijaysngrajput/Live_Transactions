"""Putting a fixed message back: it is counted once, however often it is sent."""

import pytest

from generator import play as stream
from marigold_pipeline.reader import KafkaReader
from marigold_pipeline.replay import listing, send_fixed


def test_a_fixed_message_sent_twice_is_counted_once(where):
    fixed = stream.broken().line()
    send_fixed(where, fixed)
    send_fixed(where, fixed)
    counted = []
    reader = KafkaReader(where, partitions=(0, 1, 2), watch=lambda what, **d: counted.append(what))
    reader.read_new()
    reader.close()
    assert counted.count("counted") == 1 and counted.count("seen again") == 1


def test_a_message_that_is_still_broken_is_refused(where):
    with pytest.raises(ValueError, match="still cannot be counted"):
        send_fixed(where, '{"transaction_id": "W099-0005"')


def test_an_empty_dead_letter_queue_says_so(where):
    assert "is empty" in listing(where)
