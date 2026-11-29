"""The planted cases: what goes wrong, at which moment, and what the right number is.

Sixteen cases, and three things that look wrong and are not. Each has a known moment in the
fixed stream, so each can be checked with a pencil.

A case of a later milestone is listed here with its moment and its events. Its wrong number is
written down when that milestone is built and measured, never before.
"""

from generator import planted, play, truth
from generator.catalog import ALERT_LIMIT_CENTS, QUIET_MINUTE, minute_text, money, time_text
from generator.generate import Transaction, messages, transactions


def sent_while_the_reader_is_down() -> list[Transaction]:
    """Case 1: every message sent in the ten seconds the reader is stopped."""
    return [
        t for t in messages()
        if planted.READER_DOWN_FROM <= t.sent_time < planted.READER_DOWN_UNTIL
    ]  # fmt: skip


def crash_transactions() -> list[Transaction]:
    """Case 2: the three messages the reader is working on when it crashes."""
    return [
        next(t for t in messages() if t.kind == kind and t.sent_time >= moment)
        for kind, moment in planted.CRASH_MOMENTS
    ]


def late_payments() -> list[Transaction]:
    """Payments that reach us in another minute than the one they happened in."""
    return [
        t for t in transactions()
        if t.kind == "payment" and minute_text(t.sent_time) != minute_text(t.happened_at)
    ]  # fmt: skip


def _event(t: Transaction) -> dict:
    return {
        "transaction_id": t.transaction_id,
        "kind": t.kind,
        "amount_cents": t.amount_cents,
        "merchant_category": t.merchant_category,
        "happened_at": time_text(t.happened_at),
        "event_time": time_text(t.event_time),
        "sent_time": time_text(t.sent_time),
    }


def _of(wallet: str, kind: str | None = None) -> list[Transaction]:
    return [t for t in transactions() if t.wallet_id == wallet and kind in (None, t.kind)]


def _cells(rows: list[Transaction], times: int) -> list[dict]:
    """What the dashboard shows for the minutes of these payments, if each is counted `times` times."""
    key = truth.money_per_minute(transactions())
    out: dict[tuple[str, str], dict] = {}
    for t in rows:
        if t.kind != "payment":
            continue
        cell = (minute_text(t.happened_at), t.merchant_category)
        right = key[cell]
        row = out.setdefault(
            cell,
            {
                "minute": cell[0],
                "merchant_category": cell[1],
                "right_payments": right["payments"],
                "right_amount_cents": right["amount_cents"],
                "wrong_payments": right["payments"],
                "wrong_amount_cents": right["amount_cents"],
            },
        )
        row["wrong_payments"] += times - 1
        row["wrong_amount_cents"] += (times - 1) * t.amount_cents
    return list(out.values())


def _wallets(rows: list[Transaction], times: int) -> list[dict]:
    key = truth.wallet_balance(transactions())
    return [
        {
            "wallet_id": t.wallet_id,
            "right_balance_cents": key[t.wallet_id]["balance_cents"],
            "wrong_balance_cents": key[t.wallet_id]["balance_cents"]
            + (times - 1) * t.balance_change_cents,
        }
        for t in rows
    ]


def build() -> dict:
    down = sent_while_the_reader_is_down()
    crash = crash_transactions()
    off4 = _of(planted.OFFLINE_4, "payment")
    off40 = _of(planted.OFFLINE_40, "payment")
    clock = _of(planted.WRONG_CLOCK)
    pair = _of(planted.QUICK_PAIR)[-2:]
    coffees = _of(planted.TWO_COFFEES, "payment")
    near = _of(planted.NEAR_MISS, "payment")[:3]
    alert = truth.spend_alerts(transactions())[0]
    resent, cut = play.resent(), play.broken()

    cases = [
        {
            "case": 1,
            "name": "The reader is stopped for ten seconds",
            "moment": f"{time_text(planted.READER_DOWN_FROM)} to {time_text(planted.READER_DOWN_UNTIL)}",
            "what_goes_wrong": "With nothing between the two scripts, every transaction sent in those ten seconds is lost.",
            "who": "The payments lead sees a drop that is not real. A customer's top-up does not show in their balance.",
            "first_seen": 1,
            "fixed_in": 1,
            "what_fixes_it": "Write every event to a file first. The reader follows the file, and reads what it missed when it comes back.",
            "events": [_event(t) for t in down],
            "wrong": {"lost": len(down), "doubled": 0},
            "right": {"lost": 0, "doubled": 0},
            "wrong_minutes": _cells(down, 0),
            "wrong_wallets": _wallets(down, 0),
        },
        {
            "case": 2,
            "name": "The reader crashes between writing and saving its place",
            "moment": "Three crashes: " + ", ".join(time_text(t.sent_time) for t in crash),
            "what_goes_wrong": "The reader does two things for every transaction: it counts it, and it saves its place. A crash between the two counts the transaction twice, or loses it. It depends only on which of the two comes first.",
            "who": "Customers. A payment counted twice is money that seems to vanish. A lost top-up is money that never arrived.",
            "first_seen": 1,
            "fixed_in": 3,
            "what_fixes_it": "Make counting the same transaction_id twice change nothing, and write the count and the place together.",
            "events": [_event(t) for t in crash],
            "wrong": {
                "place_saved_after_counting": {"lost": 0, "doubled": len(crash)},
                "place_saved_before_counting": {"lost": len(crash), "doubled": 0},
            },
            "right": {"lost": 0, "doubled": 0},
            "wrong_minutes_when_doubled": _cells(crash, 2),
            "wrong_wallets_when_doubled": _wallets(crash, 2),
            "wrong_minutes_when_lost": _cells(crash, 0),
            "wrong_wallets_when_lost": _wallets(crash, 0),
        },
        {
            "case": 3,
            "name": "A top-up and a payment for one wallet arrive in the wrong order",
            "moment": time_text(pair[0].happened_at),
            "what_goes_wrong": f"The wallet has {money(180)}. A top-up of {money(pair[0].amount_cents)} and a payment of {money(pair[1].amount_cents)} are 1.2 seconds apart. Read in the wrong order, the balance goes to {money(180 - pair[1].amount_cents)}.",
            "who": "The customer sees a balance below zero, or the payment is refused.",
            "first_seen": 2,
            "fixed_in": 2,
            "what_fixes_it": "Send every message with the wallet as its key. One wallet then stays in one partition, and order is kept inside a partition.",
            "events": [_event(t) for t in pair],
            "wrong": {"lowest_balance_cents": 180 - pair[1].amount_cents, "wallets_seen_below_zero": 99},
            "right": {"lowest_balance_cents": 0, "wallets_seen_below_zero_because_of_order": 0},
            "measured_with": "uv run python -m marigold_pipeline play --no-key --drill stop-one-reader   (milestone 2)",
        },
        {
            "case": 4,
            "name": "The app sends one payment twice after a timeout",
            "moment": f"{time_text(resent.sent_time)}, and again {planted.RESEND_DELAY_SECONDS} seconds later",
            "what_goes_wrong": "The same transaction_id arrives twice. A reader that only adds up counts it twice.",
            "who": "The customer, who paid once and is charged twice.",
            "first_seen": 2,
            "fixed_in": 3,
            "what_fixes_it": "An idempotent reader: the same transaction_id twice changes nothing.",
            "events": [_event(resent)],
            "wrong": {"doubled": 1, "wallet_id": resent.wallet_id, "lowest_balance_cents": -1531},
            "right": {"doubled": 0},
            "measured_with": "uv run python -m marigold_pipeline play   (milestone 2: on every run, also on a quiet day)",
        },
        {
            "case": 5,
            "name": "A reader joins or leaves the group while work is in hand",
            "moment": f"A drill of milestone 2: a second reader joins at {time_text(planted.READER_JOINS_AT)}",
            "what_goes_wrong": "Work that one reader had not committed is done again by another reader.",
            "who": "Customers and the payments lead: transactions counted twice.",
            "first_seen": 2,
            "fixed_in": 3,
            "what_fixes_it": "An idempotent reader.",
            "events": [],
            "wrong": {"doubled": 12, "messages_before_the_join": 762, "commit_every": 50, "partitions_moved": [2]},
            "right": {"doubled": 0},
            "measured_with": "uv run python -m marigold_pipeline play --drill a-reader-joins   (milestone 2. The compare script says 13: the 12, and the payment of case 4)",
        },
        {
            "case": 6,
            "name": "One message is not valid",
            "moment": f"A drill from milestone 2 on: the message sent at {time_text(cut.sent_time)} is cut off after {planted.BROKEN_KEEPS_CHARACTERS} characters",
            "what_goes_wrong": "The reader fails on it, starts again, reads it again, and fails again. Its partition stops for ever.",
            "who": "Everybody. Every transaction behind the broken message waits.",
            "first_seen": 2,
            "fixed_in": 3,
            "what_fixes_it": "A dead-letter queue: the message is set aside with its reason, and the stream moves on.",
            "events": [_event(cut)],
            "wrong": {"lost": 254, "doubled": 144, "partition_that_stops": 0, "restarts_before_giving_up": 3, "the_compare_script_says": {"lost": 147, "doubled": 38}},
            "right": {"lost": 0, "doubled": 0},
            "measured_with": "uv run python -m marigold_pipeline play --drill a-broken-message   (milestone 2. 254 and 144 are exact: the run knows every message it sent. The compare script sees only totals per wallet, and in a wallet that both loses and doubles, one hides the other)",
        },
        {
            "case": 7,
            "name": "The store is down for twenty seconds",
            "moment": "A drill of milestone 3: 12:22:00 to 12:22:20",
            "what_goes_wrong": "Without retry, the transactions of those twenty seconds are lost. With careless retry, they are doubled.",
            "who": "Customers and the payments lead.",
            "first_seen": 3,
            "fixed_in": 3,
            "what_fixes_it": "Retry with backoff and a limit, and an idempotent write.",
            "events": [],
            "wrong": None,
            "right": {"lost": 0, "doubled": 0},
            "measured_in": "milestone 3, not built yet",
        },
        {
            "case": 8,
            "name": "The app adds a field",
            "moment": "Switched on in milestone 4: from 12:30:00 every message has a new field",
            "what_goes_wrong": "An old reader must not break, and must not drop the message.",
            "who": "The data team, when the app team releases.",
            "first_seen": 4,
            "fixed_in": 4,
            "what_fixes_it": "A schema with a default value, kept in a schema registry that checks compatibility.",
            "events": [],
            "wrong": None,
            "right": None,
            "measured_in": "milestone 4, not built yet",
        },
        {
            "case": 9,
            "name": "The app renames `amount` and sends cents",
            "moment": "Switched on in milestone 4: from 12:35:00",
            "what_goes_wrong": "Every amount is empty, or 100 times too high, and still a valid number.",
            "who": "Everybody who reads money: the payments lead and every customer.",
            "first_seen": 4,
            "fixed_in": 4,
            "what_fixes_it": "The registry refuses the change before any message is sent. A message with an unknown schema goes to the dead-letter queue.",
            "events": [],
            "wrong": None,
            "right": None,
            "measured_in": "milestone 4, not built yet",
        },
        {
            "case": 10,
            "name": "A phone was offline for four minutes",
            "moment": "No signal from 12:14:10 to 12:18:21",
            "what_goes_wrong": "Three payments happened at 12:14, 12:15 and 12:17. They reach us at 12:18. A reader that uses the minute of arrival puts all three in 12:18.",
            "who": "The payments lead: three minutes are too low and one is too high.",
            "first_seen": 4,
            "fixed_in": 5,
            "what_fixes_it": "Use the event's own time, and wait for late events with a watermark.",
            "seen_in_the_numbers_from": 1,
            "events": [_event(t) for t in off4],
            "wrong": {"wrong_minute": len(off4), "counted_in_minute": minute_text(off4[0].sent_time)},
            "right": {"wrong_minute": 0, "minutes": [minute_text(t.happened_at) for t in off4]},
        },
        {
            "case": 11,
            "name": "A phone was offline for forty minutes",
            "moment": "No signal from 11:53:20 to 12:33:20",
            "what_goes_wrong": "Two payments arrive forty minutes late. Before milestone 5 they land in the wrong minute. In milestone 5 they are past the watermark, and they are dropped in silence.",
            "who": "The payments lead: money that moved is in no minute at all.",
            "first_seen": 5,
            "fixed_in": 6,
            "what_fixes_it": "Keep late events: send them to their own output, and correct the minute.",
            "seen_in_the_numbers_from": 1,
            "events": [_event(t) for t in off40],
            "wrong": {"wrong_minute": len(off40), "counted_in_minute": minute_text(off40[0].sent_time)},
            "right": {"wrong_minute": 0, "minutes": [minute_text(t.happened_at) for t in off40]},
        },
        {
            "case": 12,
            "name": "One partition gets no events for a while",
            "moment": "A drill of milestone 5",
            "what_goes_wrong": "The watermark stops, and no minute is closed.",
            "who": "The payments lead: the dashboard stops moving, with no error.",
            "first_seen": 5,
            "fixed_in": 6,
            "what_fixes_it": "A watermark per partition, and a rule for a partition that goes quiet.",
            "events": [],
            "wrong": None,
            "right": None,
            "measured_in": "milestone 5, not built yet",
        },
        {
            "case": 13,
            "name": "A phone's clock is two hours ahead",
            "moment": time_text(clock[0].sent_time),
            "what_goes_wrong": "Its event_time says 14:10. The watermark jumps two hours, and every honest event after it is late.",
            "who": "The payments lead: the dashboard goes quiet at 12:10.",
            "first_seen": 5,
            "fixed_in": 6,
            "what_fixes_it": "An event cannot happen after it was sent. Such an event_time is not trusted.",
            "events": [_event(t) for t in clock],
            "wrong": None,
            "right": {"minute_of_the_payment": minute_text(clock[1].happened_at)},
            "measured_in": "milestone 5, not built yet",
        },
        {
            "case": 14,
            "name": "Ten times the traffic for two minutes",
            "moment": "A drill of milestone 6: the load script, 12:50:00 to 12:52:00",
            "what_goes_wrong": "Lag grows, and the dashboard shows old numbers as if they were new.",
            "who": "The payments lead, on the busiest day of the year.",
            "first_seen": 6,
            "fixed_in": 7,
            "what_fixes_it": "Watch lag and freshness, and add partitions and readers.",
            "events": [],
            "wrong": None,
            "right": None,
            "measured_in": "milestone 6, not built yet",
        },
        {
            "case": 15,
            "name": "One merchant takes most of the traffic",
            "moment": "A drill of milestone 7: the load script sends most payments to merchant M18",
            "what_goes_wrong": "One partition and one reader do all the work.",
            "who": "The payments lead: one part of the dashboard is far behind.",
            "first_seen": 7,
            "fixed_in": 7,
            "what_fixes_it": "Find the hot key. Choose the key, and the number of partitions, with it in mind.",
            "events": [],
            "wrong": None,
            "right": None,
            "measured_in": "milestone 7, not built yet",
        },
        {
            "case": 16,
            "name": "We ship a bug that doubles refunds",
            "moment": "A drill of milestone 7",
            "what_goes_wrong": "Every refund gives the money back twice. A day of wrong balances.",
            "who": "Every customer who had a refund, and finance.",
            "first_seen": 7,
            "fixed_in": 7,
            "what_fixes_it": "Fix the code, replay the events from the log, and prove the numbers equal the answer key.",
            "events": [],
            "wrong": None,
            "right": None,
            "measured_in": "milestone 7, not built yet",
        },
    ]

    looks_wrong_is_not = [
        {
            "id": "A",
            "name": "The same amount at the same shop, twice",
            "moment": time_text(coffees[0].happened_at),
            "what_you_see": f"Wallet {planted.TWO_COFFEES} pays {money(coffees[0].amount_cents)} at Kettle & Cup, and the same again 35 seconds later.",
            "why_it_is_right": "Two coffees. The two messages have two different transaction ids. A duplicate has the same id.",
            "what_a_pipeline_must_do": "Count both.",
            "events": [_event(t) for t in coffees],
        },
        {
            "id": "B",
            "name": "A minute with no payments at all",
            "moment": minute_text(QUIET_MINUTE),
            "what_you_see": "Nothing happens for one whole minute, before lunch. No row for that minute.",
            "why_it_is_right": "Nobody paid. The minutes before and after are normal.",
            "what_a_pipeline_must_do": "Not invent a row, and not raise an alert.",
            "events": [],
        },
        {
            "id": "C",
            "name": "A real rise at lunchtime",
            "moment": "From 12:00",
            "what_you_see": "About twice as many transactions per minute as before 12:00.",
            "why_it_is_right": "People buy lunch.",
            "what_a_pipeline_must_do": "Keep up, and not call it a fault.",
            "events": [],
        },
        {
            "id": "D",
            "name": "A wallet fifty cents under the alert limit",
            "moment": time_text(near[0].happened_at),
            "what_you_see": f"Wallet {planted.NEAR_MISS} pays {money(sum(t.amount_cents for t in near))} in three payments inside five minutes.",
            "why_it_is_right": f"The risk team's rule is more than {money(ALERT_LIMIT_CENTS)}. This is under it.",
            "what_a_pipeline_must_do": "Raise no alert.",
            "events": [_event(t) for t in near],
        },
    ]
    return {
        "about": "The planted cases of the fixed stream. Money is in whole cents. A case that says 'not built yet' gets its wrong number when its milestone is built and measured.",
        "cases": cases,
        "looks_wrong_and_is_not": looks_wrong_is_not,
        "the_one_true_alert": alert,
    }
