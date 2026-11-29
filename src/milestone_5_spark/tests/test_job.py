"""The contract and the clock rule, as Spark expressions, on small tables. Spark only: no container."""

import pytest

from marigold_pipeline import schemas
from marigold_pipeline.job import judged, session

pytestmark = pytest.mark.needs_spark
COLUMNS = [
    "transaction_id",
    "wallet_id",
    "kind",
    "amount",
    "merchant_id",
    "merchant_category",
    "event_time",
    "sent_time",
]
GOOD = (
    "W001-0001",
    "W001",
    "payment",
    "18.40",
    "M06",
    "cafe",
    "2026-11-27T12:07:31.250",
    "2026-11-27T12:07:31.500",
)


def reasons(*rows, guard_clock=True) -> list:
    schema = ", ".join(f"{c} string" for c in COLUMNS)  # every field is text, as Avro gives it
    frame = session().createDataFrame(list(rows), schema)
    return [r.reason for r in judged(frame, guard_clock).collect()]


def changed(**fields) -> tuple:
    row = dict(zip(COLUMNS, GOOD))
    row.update(fields)
    return tuple(row[c] for c in COLUMNS)


def test_a_good_message_breaks_no_rule():
    assert reasons(GOOD) == [None]


def test_each_rule_of_the_contract_gives_its_own_reason():
    found = reasons(
        changed(wallet_id=""),
        changed(kind="gift"),
        changed(amount="1840"),
        changed(amount="0.00"),
        changed(merchant_category=""),
    )
    rules = [rule for rule, _ in schemas.CONTRACT]
    assert found == [
        "contract: " + rules[0],
        "contract: " + rules[1],
        "contract: " + rules[2],
        "contract: " + rules[2],
        "contract: " + rules[3],
    ]


def test_a_message_with_no_schema_is_set_aside_as_such():
    assert reasons(tuple([None] * len(COLUMNS))) == ["no known schema"]


def test_an_event_two_hours_after_it_was_sent_breaks_the_clock_rule():
    wrong_clock = changed(event_time="2026-11-27T14:10:00.000", sent_time="2026-11-27T12:10:00.541")
    assert reasons(wrong_clock) == ["contract: " + schemas.CLOCK_RULE]
    assert reasons(wrong_clock, guard_clock=False) == [None]


def test_a_clock_a_little_ahead_is_still_trusted():
    thirty_seconds = changed(
        event_time="2026-11-27T12:08:00.000", sent_time="2026-11-27T12:07:30.000"
    )
    assert reasons(thirty_seconds) == [None]


def test_a_late_event_is_not_a_wrong_clock():
    four_minutes_late = changed(
        event_time="2026-11-27T12:14:40.000", sent_time="2026-11-27T12:18:21.000"
    )
    assert reasons(four_minutes_late) == [None]
