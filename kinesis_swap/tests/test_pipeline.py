"""The whole stream through Kinesis, with milestone 3's drills, and the one drill only Kinesis has.

Each drill is run with milestone 3's reader (the id check, "exactly-once"). Where milestone 3
showed the fault with milestone 2's reader ("at-least-once"), the same fault is shown here too:
the transport changed, the fault did not.
"""

import base64
import time

import pytest

from drills import plan
from generator import play as stream
from marigold_pipeline import kinesis_tools, leases
from marigold_pipeline.pipeline import order_breaks, play

TRIM_HORIZON, LeaseLost, Leases = leases.TRIM_HORIZON, leases.LeaseLost, leases.Leases


def counts(run) -> tuple[int, int]:
    return run.result["lost"], run.result["doubled"]


def test_a_quiet_day_equals_the_answer_key_but_for_the_minutes(where):
    run = play(where=where)
    assert counts(run) == (0, 0) and run.result["wrong_minute"] == 5  # the minute is still sent_time: milestone 5 fixes it
    assert (run.sent, run.counted, run.seen_again) == (len(stream.stream()), len(stream.in_order()), 1)  # the payment the app sends twice
    assert run.below_zero == {} and run.order_breaks == 0
    assert {row["shard"] for row in run.leases} == set(run.shard_of.values())  # one lease per shard, every shard used


# ---- The reader crashes between counting and saving its place


def test_crash_the_reader_without_the_id_check_counts_twice(where):
    run = play(plan.crash_the_reader(), where, guarantee="at-least-once")
    assert run.crashes == 3 and run.result["lost"] == 0
    assert run.counted_again == run.result["doubled"] > 3  # every record since the last checkpoint, three times, and the resent payment


def test_crash_the_reader_with_the_id_check_counts_nothing_twice(where):
    run = play(plan.crash_the_reader(), where)
    assert run.crashes == 3 and counts(run) == (0, 0) and run.counted_again == 0
    assert run.seen_again > 3  # the records were delivered again; they were not counted again


# ---- A second reader joins, and steals a lease


def test_a_reader_joins_takes_over_a_lease_and_counts_nothing_twice(where):
    run = play(plan.a_reader_joins(), where)
    assert len(run.moved) == 1 and counts(run) == (0, 0)
    assert run.seen_again > 1  # the work the first reader had not checkpointed was read again by the second
    assert {row["owner"] for row in run.leases} == {"reader-a", "reader-b"}


def test_a_reader_joins_without_the_id_check_counts_the_work_in_hand_again(where):
    run = play(plan.a_reader_joins(), where, guarantee="at-least-once")
    assert run.moved and run.counted_again > 1


# ---- One message is not valid


def test_a_broken_message_is_set_aside_in_the_dead_letter_stream_and_put_back(where):
    run = play(plan.a_broken_message(), where, replay_fixed=True)
    assert run.set_aside == 1 and run.replayed == 1
    assert counts(run) == (0, 0) and run.never_counted == 0 and run.counted_again == 0
    [letter] = kinesis_tools.dead_letters(where)
    assert letter["reason"] == "not valid JSON" and letter["partition_key"] == stream.broken().wallet_id
    assert base64.b64decode(letter["data_b64"]).decode() == next(m.text for m in stream.stream(("broken",)) if m.extra == "broken")


def test_the_readers_stop_and_start_again_from_their_checkpoints(where):
    run = play(plan.stop_the_reader(), where)
    assert counts(run) == (0, 0) and run.starts == 6


# ---- Only on Kinesis: a shard is split while it is read


def test_split_a_shard_the_reader_finishes_the_parent_then_the_children(where):
    run = play("split-a-shard", where)
    assert counts(run) == (0, 0) and run.never_counted == 0 and run.counted_again == 0
    assert run.order_breaks == 0
    assert len(run.split["children"]) == 2 and run.split["records_in_parent"] > 0
    shards = {s["ShardId"]: s for s in kinesis_tools.shards(where)}
    assert not kinesis_tools.is_open(shards[run.split["parent"]]) and all(kinesis_tools.is_open(shards[c]) for c in run.split["children"])
    assert any(run.shard_of[t] in run.split["children"] for t in run.shard_of)  # new records really went to the children


def test_split_a_shard_reading_the_children_at_once_breaks_the_order_per_wallet(where):
    run = play("split-a-shard", where, parent_first=False)
    assert counts(run) == (0, 0)  # nothing lost or doubled: the totals do not care about order
    assert run.order_breaks > 0  # but a wallet's later payment was counted before its earlier top-up


# ---- The lease table: every write is conditional


def test_a_stale_owner_cannot_checkpoint(where):
    now = [1000.0]
    leases = Leases(where, seconds=10, clock=lambda: now[0])
    leases.make_table()
    leases.ensure("shard-x")
    assert leases.take("shard-x", "reader-1")["checkpoint"] == TRIM_HORIZON
    leases.checkpoint("shard-x", "reader-1", "17")
    with pytest.raises(LeaseLost):
        leases.take("shard-x", "reader-2")  # held, and not expired
    now[0] += 11  # reader-1 stops renewing; its lease expires
    assert leases.take("shard-x", "reader-2")["checkpoint"] == "17"  # the new owner starts after the last record dealt with
    with pytest.raises(LeaseLost):
        leases.checkpoint("shard-x", "reader-1", "18")  # the old owner is refused
    with pytest.raises(LeaseLost):
        leases.renew("shard-x", "reader-1")
    assert leases.get("shard-x")["owner"] == "reader-2" and leases.get("shard-x")["checkpoint"] == "17"


def test_a_steal_with_an_old_counter_is_refused(where):
    leases = Leases(where)
    leases.make_table()
    leases.ensure("shard-y")
    seen = leases.take("shard-y", "reader-1")["counter"]
    leases.renew("shard-y", "reader-1")  # the counter moves on
    with pytest.raises(LeaseLost):
        leases.steal("shard-y", "reader-2", seen)
    assert leases.steal("shard-y", "reader-2", leases.get("shard-y")["counter"])["owner"] == "reader-2"


@pytest.mark.needs_nothing
def test_order_breaks_counts_a_wallet_going_backwards():
    sent = {"a1": 0, "b1": 1, "a2": 2, "a3": 3}
    wallet = {"a1": "A", "a2": "A", "a3": "A", "b1": "B"}
    assert order_breaks(["a1", "b1", "a2", "a3"], sent, wallet) == 0
    assert order_breaks(["a1", "a3", "b1", "a2"], sent, wallet) == 1


def test_a_run_takes_seconds_not_minutes(where):
    began = time.monotonic()
    play(where=where)
    assert time.monotonic() - began < 60
