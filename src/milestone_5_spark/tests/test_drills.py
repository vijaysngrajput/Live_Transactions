"""The store drill runs on real time: Postgres is stopped for twenty seconds while the Spark job runs."""

from drills import stop_the_store


def test_the_store_down_for_twenty_seconds_counts_nothing_twice_and_loses_no_more_than_a_quiet_day():
    found = stop_the_store.run(5)
    assert found["down_seconds"] >= 20 and found["doubled"] == 0
    # W102's two messages are always set aside by the clock rule. W077's two late payments are dropped
    # only if the watermark passed them before they arrived: after the store comes back, the job reads
    # the backlog in one big batch, and the watermark moves in one big step. So lost is 2, 3 or 4.
    assert 2 <= found["lost"] <= 4
