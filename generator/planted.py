"""The hand-chosen part of the stream.

Seven wallets are not random. Each one carries a case you can check with a pencil:
a phone with no signal, a phone with a wrong clock, a wallet the risk team must be told
about, and three things that look wrong and are not.

A row is: wallet, kind, cents, merchant, when it really happened, and two optional things:
`sent` (when the phone managed to send it, if not at once) and `clock_ahead_hours`.
"""

from datetime import datetime

DAY = (2026, 11, 27)


def at(hour: int, minute: int, second: float = 0.0) -> datetime:
    whole = int(second)
    return datetime(*DAY, hour, minute, whole, int(round((second - whole) * 1000)) * 1000)


# The wallets below are left out of the random part of the stream.
OFFLINE_4 = "W031"  # no signal for four minutes
OFFLINE_40 = "W077"  # no signal for forty minutes
WRONG_CLOCK = "W102"  # the phone's clock is two hours ahead
BIG_SPENDER = "W058"  # the one true spend alert
NEAR_MISS = "W059"  # $149.50 in five minutes: no alert
TWO_COFFEES = "W044"  # the same amount at the same shop, twice. Real
QUICK_PAIR = "W090"  # a top-up, and a payment 1.2 seconds later

HAND_CHOSEN_WALLETS = (
    OFFLINE_4, OFFLINE_40, WRONG_CLOCK, BIG_SPENDER, NEAR_MISS, TWO_COFFEES, QUICK_PAIR,
)  # fmt: skip

HAND_CHOSEN = [
    # A phone with no signal from 12:14:10 to 12:18:21. It pays three times. A tap works with
    # no signal: the phone keeps the payment and sends it when the signal is back.
    {"wallet": OFFLINE_4, "kind": "top_up", "cents": 6000, "at": at(12, 5, 10)},
    {"wallet": OFFLINE_4, "kind": "payment", "cents": 480, "merchant": "M06", "at": at(12, 14, 40), "sent": at(12, 18, 21.3)},
    {"wallet": OFFLINE_4, "kind": "payment", "cents": 2315, "merchant": "M02", "at": at(12, 15, 55), "sent": at(12, 18, 21.35)},
    {"wallet": OFFLINE_4, "kind": "payment", "cents": 290, "merchant": "M11", "at": at(12, 17, 5), "sent": at(12, 18, 21.4)},
    # A phone with no signal from 11:53 to 12:33: forty minutes, on a ferry.
    {"wallet": OFFLINE_40, "kind": "top_up", "cents": 8000, "at": at(11, 40, 20)},
    {"wallet": OFFLINE_40, "kind": "payment", "cents": 3100, "merchant": "M17", "at": at(11, 53, 20), "sent": at(12, 33, 20.1)},
    {"wallet": OFFLINE_40, "kind": "payment", "cents": 1260, "merchant": "M14", "at": at(12, 1, 45), "sent": at(12, 33, 20.15)},
    # A phone whose clock is two hours ahead. Its event_time says 14:10 and 14:26.
    {"wallet": WRONG_CLOCK, "kind": "top_up", "cents": 5000, "at": at(12, 10, 0), "clock_ahead_hours": 2},
    {"wallet": WRONG_CLOCK, "kind": "payment", "cents": 625, "merchant": "M07", "at": at(12, 26, 30), "clock_ahead_hours": 2},
    # $154.50 in three payments, inside 3 minutes 10 seconds. The risk team must be told.
    {"wallet": BIG_SPENDER, "kind": "top_up", "cents": 20000, "at": at(12, 30, 5)},
    {"wallet": BIG_SPENDER, "kind": "payment", "cents": 5800, "merchant": "M18", "at": at(12, 36, 10)},
    {"wallet": BIG_SPENDER, "kind": "payment", "cents": 4750, "merchant": "M01", "at": at(12, 37, 40)},
    {"wallet": BIG_SPENDER, "kind": "payment", "cents": 4900, "merchant": "M13", "at": at(12, 39, 20)},
    # $149.50 in three payments, inside 4 minutes 45 seconds. Fifty cents under the limit. No alert.
    {"wallet": NEAR_MISS, "kind": "top_up", "cents": 20000, "at": at(12, 31, 0)},
    {"wallet": NEAR_MISS, "kind": "payment", "cents": 5500, "merchant": "M16", "at": at(12, 40, 5)},
    {"wallet": NEAR_MISS, "kind": "payment", "cents": 4650, "merchant": "M03", "at": at(12, 42, 15)},
    {"wallet": NEAR_MISS, "kind": "payment", "cents": 4800, "merchant": "M12", "at": at(12, 44, 50)},
    {"wallet": NEAR_MISS, "kind": "payment", "cents": 2000, "merchant": "M05", "at": at(12, 46, 30)},
    # Two coffees, 35 seconds apart: the same shop, the same amount, two different ids. Both are real.
    {"wallet": TWO_COFFEES, "kind": "top_up", "cents": 4000, "at": at(11, 58, 30)},
    {"wallet": TWO_COFFEES, "kind": "payment", "cents": 375, "merchant": "M06", "at": at(12, 8, 12)},
    {"wallet": TWO_COFFEES, "kind": "payment", "cents": 375, "merchant": "M06", "at": at(12, 8, 47)},
    # $1.80 left. A top-up of $50.00, and 1.2 seconds later a payment of $36.40.
    # In the right order the wallet never goes below zero. Swap the two, and it is at -$34.60.
    {"wallet": QUICK_PAIR, "kind": "top_up", "cents": 2000, "at": at(11, 35, 0)},
    {"wallet": QUICK_PAIR, "kind": "payment", "cents": 1820, "merchant": "M02", "at": at(11, 50, 10)},
    {"wallet": QUICK_PAIR, "kind": "top_up", "cents": 5000, "at": at(12, 12, 3)},
    {"wallet": QUICK_PAIR, "kind": "payment", "cents": 3640, "merchant": "M04", "at": at(12, 12, 4.2)},
]

# ---- The drills of milestone 1 ----------------------------------------------------------
# A drill stops a part at a known moment of the stream, so everybody gets the same numbers.

# The reader is stopped for ten seconds.
READER_DOWN_FROM = at(12, 20, 0)
READER_DOWN_UNTIL = at(12, 20, 10)

# The reader crashes three times, each time between its two lines: once on a top-up, once on a
# payment, once on a refund. Each is the first message of that kind sent at or after the moment.
CRASH_MOMENTS = (
    ("top_up", at(11, 47, 0)),
    ("payment", at(12, 20, 30)),
    ("refund", at(12, 40, 0)),
)

# ---- Switched on from milestone 2 --------------------------------------------------------

# The app sends one payment twice. Its first try timed out, so it tries again four seconds
# later, with the same transaction_id. It is the first payment sent at or after this moment.
RESEND_AFTER = at(12, 25, 0)
RESEND_DELAY_SECONDS = 4

# One message is not valid: the phone cut it off in the middle. It is the first payment sent
# at or after this moment. A drill switches it on.
BROKEN_AFTER = at(12, 27, 0)
BROKEN_KEEPS_CHARACTERS = 58

# One reader of three is stopped for ten seconds, at the moment wallet W090 adds $50.00
# and pays $36.40 just after.
ONE_READER_DOWN_FROM = at(12, 12, 0)
ONE_READER_DOWN_UNTIL = at(12, 12, 10)

# A second reader joins the group while the first has work that it has not committed.
READER_JOINS_AT = at(12, 20, 33)

# ---- Switched on from milestone 4 --------------------------------------------------------

# The app team releases a new version: from this moment every message has one more field,
# "channel", that says where the customer tapped. A safe change, if it has a default.
NEW_FIELD_FROM = at(12, 30, 0)
NEW_FIELD = ("channel", "app")

# The app team releases again: from this moment the money is sent in cents. Two ways it goes
# wrong. "renamed": the field `amount` is renamed `amount_cents` and holds a whole number.
# "cents": the field keeps its name, and holds cents: "1840" where "18.40" was meant.
IN_CENTS_FROM = at(12, 35, 0)

# ---- Switched on from milestone 5 --------------------------------------------------------

# One partition gets no events for ten minutes: its phones' messages are held back, then all
# arrive at once. The partition is chosen by the wallet, the key, as every message is.
QUIET_PARTITION = 0
QUIET_FROM = at(12, 40, 0)
QUIET_UNTIL = at(12, 50, 0)
