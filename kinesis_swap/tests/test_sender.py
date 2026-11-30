"""The sender keeps each wallet's order, even when Kinesis refuses part of a call."""

import pytest

from generator.play import stream
from marigold_pipeline import sender as sender_module
from marigold_pipeline.config import Space

pytestmark = pytest.mark.needs_nothing


class RefusesSomeOnce:
    """A Kinesis that refuses every third record the first time it sees it, and keeps what it takes in order."""

    def __init__(self):
        self.calls, self.taken, self.seen = [], [], set()

    def put_records(self, StreamName, Records):  # noqa: N803 (boto3's names)
        self.calls.append([r["PartitionKey"] for r in Records])
        answer = []
        for i, record in enumerate(Records):
            if i % 3 == 0 and record["Data"] not in self.seen:
                self.seen.add(record["Data"])
                answer.append({"ErrorCode": "ProvisionedThroughputExceededException"})
            else:
                self.taken.append(record)
                answer.append({"ShardId": "shardId-000000000000", "SequenceNumber": str(len(self.taken))})
        return {"FailedRecordCount": sum("ErrorCode" in a for a in answer), "Records": answer}


def test_no_call_holds_two_records_of_one_wallet_and_every_wallet_keeps_its_order(monkeypatch):
    fake = RefusesSomeOnce()
    monkeypatch.setattr(sender_module, "kinesis", lambda: fake)
    monkeypatch.setattr(sender_module.time, "sleep", lambda seconds: None)
    sender = sender_module.Sender(Space("k_offline"))
    messages = list(stream())
    for message in messages:
        sender.send(message)
    sender.flush()

    assert all(len(call) == len(set(call)) for call in fake.calls)
    assert sender.resent > 0 and sender.sent == len(messages) == len(fake.taken)
    sent_order, taken_order = {}, {}
    for message in messages:
        sent_order.setdefault(message.wallet_id, []).append(message.text.encode())
    for record in fake.taken:
        taken_order.setdefault(record["PartitionKey"], []).append(record["Data"])
    assert taken_order == sent_order
