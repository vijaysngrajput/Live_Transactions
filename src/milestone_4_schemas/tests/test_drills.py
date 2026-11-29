"""The store drill runs on real time: Postgres is stopped for twenty seconds while the stream plays, in Avro."""

from drills import stop_the_store


def test_the_store_down_for_twenty_seconds_loses_and_doubles_nothing():
    found = stop_the_store.run(4)
    assert found["down_seconds"] >= 20 and (found["lost"], found["doubled"], found["reader_restarts"]) == (0, 0, 0)
