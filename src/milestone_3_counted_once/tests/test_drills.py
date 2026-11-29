"""Case 7 runs on real time: Postgres is stopped for twenty seconds while the stream plays."""

from drills import stop_the_store


def test_case_7_the_store_is_down_for_twenty_seconds_and_nothing_is_lost_or_doubled():
    found = stop_the_store.run(3)
    assert found["down_seconds"] >= 20
    assert (found["lost"], found["doubled"], found["reader_restarts"]) == (0, 0, 0)


def test_case_7_the_fault_milestone_2_s_readers_crash_and_count_again():
    found = stop_the_store.run(2)
    assert found["lost"] == 0 and found["doubled"] > 0 and found["reader_restarts"] > 0
