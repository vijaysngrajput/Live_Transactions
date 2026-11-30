"""The nightly batch total adds the day up again from the log, with its own code, and equals the answer key."""

from generator import play as stream
from marigold_pipeline import batch_total, kafka_tools
from marigold_pipeline.config import STORE
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import make_tables

from .conftest import new_space, remove


def test_the_batch_total_of_the_whole_log_equals_the_answer_key():
    where = new_space()
    try:
        kafka_tools.reset(where)
        make_tables(STORE, where.schema, empty=True)
        sender = Sender(where, version=2)
        for message in stream.stream(("resend",)):
            sender.send(message)
        sender.flush()
        found = batch_total.run(where)
        assert found["against_key"]["equal"], found["against_key"]
    finally:
        remove(where)
