"""The sender and the key: the same key always lands in the same partition."""

from generator import play as stream
from marigold_pipeline.sender import Sender


def test_one_wallet_is_always_in_one_partition(where):
    sender = Sender(where, keyed=True)
    for message in stream.stream():
        sender.send(message)
    sender.flush()
    by_wallet: dict[str, set] = {}
    for transaction_id, partition in sender.partition_of.items():
        by_wallet.setdefault(transaction_id[:4], set()).add(partition)
    assert len(by_wallet) == 120 and all(len(found) == 1 for found in by_wallet.values())
    sizes = [sum(1 for p in sender.partition_of.values() if p == n) for n in range(3)]
    assert sizes == [602, 485, 474]  # the rule is fixed, so this is the same on every computer
    assert sender.partition_of["W090-0003"] == sender.partition_of["W090-0004"] == 2


def test_with_no_key_one_wallet_is_spread_over_the_partitions(where):
    sender = Sender(where, keyed=False)
    for message in stream.stream()[:600]:
        sender.send(message)
    sender.flush()
    found = {p for t, p in sender.partition_of.items() if t.startswith("W038")}
    assert found == {0, 1, 2}
