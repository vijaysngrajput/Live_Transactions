"""The container drills: Postgres, then broker 2, stopped for twenty seconds of the computer's clock
while the stream plays through the Flink job at thirty times real speed."""

from drills import stop_the_broker, stop_the_store


def test_the_store_down_for_twenty_seconds_loses_and_doubles_nothing():
    found = stop_the_store.run(6)
    assert found["down_seconds"] >= 20 and (found["lost"], found["doubled"]) == (0, 0)


def test_broker_2_down_for_twenty_seconds_loses_and_doubles_nothing():
    found = stop_the_broker.run(6)
    assert found["down_seconds"] >= 20 and (found["lost"], found["doubled"]) == (0, 0)
