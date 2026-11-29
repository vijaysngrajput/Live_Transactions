"""The fixed stream: the same every time, and built the way the proposal says."""

import json
from collections import Counter
from datetime import timedelta

from generator import cases, generate, key_files, planted, play, truth
from generator.catalog import (
    ALERT_LIMIT_CENTS,
    MERCHANTS,
    QUIET_MINUTE,
    STREAM_END,
    STREAM_START,
    minute_text,
)


def test_playing_the_stream_twice_gives_the_same_events_both_times():
    first = generate.lines()
    generate.transactions.cache_clear()
    generate.messages.cache_clear()
    assert generate.lines() == first
    assert len(first) == 1561


def test_the_stream_in_numbers():
    all_of_them = generate.transactions()
    kinds = Counter(t.kind for t in all_of_them)
    assert (kinds["top_up"], kinds["payment"], kinds["refund"]) == (358, 1152, 51)
    assert len({t.wallet_id for t in all_of_them}) == 120
    assert all(STREAM_START <= t.happened_at < STREAM_END for t in all_of_them)
    assert len({t.transaction_id for t in all_of_them}) == len(all_of_them)


def test_a_message_has_eight_fields_and_all_are_text():
    message = json.loads(generate.lines()[0])
    assert tuple(message) == generate.FIELDS
    assert all(isinstance(value, str) for value in message.values())
    top_up = next(t for t in generate.messages() if t.kind == "top_up").message()
    assert top_up["merchant_id"] == "" and top_up["merchant_category"] == ""
    payment = next(t for t in generate.messages() if t.kind == "payment")
    assert payment.message()["merchant_category"] == MERCHANTS[payment.merchant_id][1]


def test_messages_are_in_the_order_they_were_sent():
    sent = [t.sent_time for t in generate.messages()]
    assert sent == sorted(sent)
    assert all(t.sent_time >= t.happened_at for t in generate.messages())


def test_no_wallet_is_ever_below_zero_in_the_true_order():
    assert min(truth.lowest_balance(generate.transactions()).values()) == 0


def test_one_wallet_sends_its_own_transactions_in_order():
    last = {}
    for t in generate.messages():
        number = int(t.transaction_id[-4:])
        assert number == last.get(t.wallet_id, 0) + 1
        last[t.wallet_id] = number


def test_only_the_two_offline_phones_send_a_payment_in_another_minute():
    late = cases.late_payments()
    assert [t.transaction_id for t in late] == [
        "W077-0002", "W077-0003", "W031-0002", "W031-0003", "W031-0004",
    ]  # fmt: skip
    four = [t for t in late if t.wallet_id == planted.OFFLINE_4]
    assert {minute_text(t.sent_time) for t in four} == {"2026-11-27T12:18"}
    forty = [t for t in late if t.wallet_id == planted.OFFLINE_40]
    assert forty[0].sent_time - forty[0].happened_at == timedelta(minutes=40, milliseconds=100)


def test_the_phone_with_the_wrong_clock_is_two_hours_ahead():
    for t in generate.transactions():
        ahead = t.event_time - t.happened_at
        assert ahead == (timedelta(hours=2) if t.wallet_id == planted.WRONG_CLOCK else timedelta(0))


def test_the_quiet_minute_has_no_transactions_and_lunch_is_busier():
    per_minute = Counter(minute_text(t.happened_at) for t in generate.transactions())
    assert minute_text(QUIET_MINUTE) not in per_minute
    before = sum(n for m, n in per_minute.items() if m < "2026-11-27T12:00") / 29
    lunch = sum(n for m, n in per_minute.items() if "2026-11-27T12:00" <= m < "2026-11-27T12:45") / 45
    assert lunch > 2 * before


def test_there_is_exactly_one_spend_alert_and_one_near_miss():
    alerts = truth.spend_alerts(generate.transactions())
    assert [(a["wallet_id"], a["spent_cents"]) for a in alerts] == [(planted.BIG_SPENDER, 15450)]
    near = [t for t in generate.transactions() if t.wallet_id == planted.NEAR_MISS and t.kind == "payment"]
    assert sum(t.amount_cents for t in near[:3]) == ALERT_LIMIT_CENTS - 50


def test_two_coffees_have_two_ids():
    one, two = [t for t in generate.transactions() if t.wallet_id == planted.TWO_COFFEES and t.kind == "payment"]
    assert (one.amount_cents, one.merchant_id) == (two.amount_cents, two.merchant_id) == (375, "M06")
    assert one.transaction_id != two.transaction_id


def test_the_ten_seconds_of_the_first_drill_hold_four_messages():
    down = cases.sent_while_the_reader_is_down()
    assert [(t.transaction_id, t.kind, t.amount_cents) for t in down] == [
        ("W047-0010", "payment", 252),
        ("W092-0014", "payment", 563),
        ("W037-0001", "top_up", 5000),
        ("W002-0017", "payment", 2706),
    ]


def test_the_reader_crashes_on_a_top_up_a_payment_and_a_refund():
    assert [(t.transaction_id, t.kind, t.amount_cents) for t in cases.crash_transactions()] == [
        ("W098-0001", "top_up", 6000),
        ("W106-0007", "payment", 1978),
        ("W024-0011", "refund", 821),
    ]


def test_the_stream_can_be_played_in_parts_and_at_a_rate():
    part = play.in_order(planted.at(12, 14), planted.at(12, 19))
    assert part and all(planted.at(12, 14) <= t.sent_time < planted.at(12, 19) for t in part)
    waits = []
    fast = list(play.at_speed(1000.0, end=planted.at(11, 31), sleep=waits.append, clock=lambda: 0.0))
    assert fast == play.in_order(end=planted.at(11, 31)) and max(waits) < 0.06
    load = list(play.at_rate(500, 4, sleep=lambda s: None, clock=lambda: 0.0))
    assert len(load) == 2000 and len({json.loads(line)["transaction_id"] for line in load}) == 2000


def test_the_answer_key_files_are_what_the_generator_makes_now():
    assert key_files.up_to_date(), "Run: uv run python -m generator key"


def test_the_answer_key_adds_up():
    key = json.loads(key_files.ANSWER_KEY.read_text())
    assert sum(row["payments"] for row in key["money_per_minute"]) == key["stream"]["payments"] == 1152
    assert sum(row["transactions"] for row in key["wallet_balance"]) == key["stream"]["transactions"]
    assert sum(row["amount_cents"] for row in key["money_per_minute"]) == key["stream"]["payments_cents"]
    assert all(row["balance_cents"] >= 0 for row in key["wallet_balance"])


def test_every_planted_case_says_when_it_is_seen_and_what_fixes_it():
    planted_cases = json.loads(key_files.PLANTED_CASES.read_text())
    assert [c["case"] for c in planted_cases["cases"]] == list(range(1, 17))
    for case in planted_cases["cases"]:
        assert 1 <= case["first_seen"] <= case["fixed_in"] <= 7
        assert case["name"] and case["moment"] and case["what_goes_wrong"] and case["what_fixes_it"]
    assert [c["id"] for c in planted_cases["looks_wrong_and_is_not"]] == ["A", "B", "C", "D"]


def test_from_milestone_2_one_payment_is_sent_twice_with_the_same_id():
    sent = play.stream()
    assert len(sent) == 1562 and [m.transaction_id for m in sent if m.extra] == ["W011-0004"]
    first, again = [m for m in sent if m.transaction_id == "W011-0004"]
    assert (again.sent_time - first.sent_time).total_seconds() == 4
    assert json.loads(first.text)["amount"] == json.loads(again.text)["amount"] == "15.95"
    assert [m.sent_time for m in sent] == sorted(m.sent_time for m in sent)


def test_a_drill_can_cut_one_message_off_so_it_is_not_valid_json():
    cut = [m for m in play.stream(("resend", "broken")) if m.extra == "broken"]
    assert [(m.transaction_id, m.wallet_id, len(m.text)) for m in cut] == [("W099-0005", "W099", 58)]
    try:
        json.loads(cut[0].text)
    except ValueError:
        return
    raise AssertionError("the broken message must not be valid JSON")


def test_the_plain_stream_of_milestone_1_is_unchanged():
    assert [m.text for m in play.stream(())] == generate.lines()
