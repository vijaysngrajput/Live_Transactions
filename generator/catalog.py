"""The fixed facts of Marigold Pay: the day, the wallets, the merchants, the alert rule.

Everything here is fictional. Nothing here is random: the random part is in generate.py,
and it always starts from the same seed.
"""

from datetime import datetime, timedelta

SEED = 20261127

# One Friday lunchtime. One clock for everybody: this project has no time zones.
STREAM_START = datetime(2026, 11, 27, 11, 30, 0)
STREAM_END = datetime(2026, 11, 27, 13, 0, 0)
MINUTES = int((STREAM_END - STREAM_START).total_seconds() // 60)  # 90

KINDS = ("top_up", "payment", "refund")

# 120 wallets. Every wallet is empty at 11:30, so the first thing a customer does is add money.
WALLETS = [f"W{n:03d}" for n in range(1, 121)]

# merchant_id: (name, category)
MERCHANTS = {
    "M01": ("Fennel & Rye Market", "groceries"),
    "M02": ("Corner Basket", "groceries"),
    "M03": ("Greenway Foods", "groceries"),
    "M04": ("Daily Pantry", "groceries"),
    "M05": ("Slow Drip", "cafe"),
    "M06": ("Kettle & Cup", "cafe"),
    "M07": ("Bean Street", "cafe"),
    "M08": ("The Morning Counter", "cafe"),
    "M09": ("Paper Cup Coffee", "cafe"),
    "M10": ("City Tram", "transport"),
    "M11": ("Harbour Ferry", "transport"),
    "M12": ("Linden Pharmacy", "pharmacy"),
    "M13": ("Wellspring Chemist", "pharmacy"),
    "M14": ("Corner Dispensary", "pharmacy"),
    "M15": ("Noodle Yard", "restaurant"),
    "M16": ("Oak Table", "restaurant"),
    "M17": ("Saffron House", "restaurant"),
    "M18": ("The Lunch Room", "restaurant"),
    "M19": ("Brick Oven", "restaurant"),
    "M20": ("Rail Link", "transport"),
}
CATEGORIES = ("cafe", "groceries", "pharmacy", "restaurant", "transport")

# A believable payment for each category, in cents: smallest and largest.
AMOUNT_RANGE = {
    "cafe": (250, 1400),
    "groceries": (800, 6000),
    "pharmacy": (400, 3500),
    "restaurant": (900, 5500),
    "transport": (150, 900),
}
TOP_UP_AMOUNTS = (2000, 3000, 4000, 5000, 6000, 8000, 10000)

# Transactions per minute. Lunch starts at 12:00: that rise is real, and it is not a fault.
QUIET_MINUTE = datetime(2026, 11, 27, 11, 43)  # nobody pays for one whole minute. Also not a fault.


def rate_per_minute(minute: datetime) -> int:
    if minute == QUIET_MINUTE:
        return 0
    if minute < datetime(2026, 11, 27, 12, 0):
        return 10
    if minute < datetime(2026, 11, 27, 12, 45):
        return 22
    return 15


# The risk team's rule: a wallet that pays more than $150.00 inside five minutes.
ALERT_LIMIT_CENTS = 15000
ALERT_WINDOW = timedelta(minutes=5)


def minute_text(moment: datetime) -> str:
    """A minute as text: 2026-11-27T12:07. The answer key and every dashboard table use this form."""
    return moment.strftime("%Y-%m-%dT%H:%M")


def time_text(moment: datetime) -> str:
    """A moment as text, to the millisecond: 2026-11-27T12:07:31.250."""
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}"


def parse_time(text: str) -> datetime:
    return datetime.fromisoformat(text)


def money(cents: int) -> str:
    """Whole cents as dollars: 1840 becomes $18.40."""
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def amount_text(cents: int) -> str:
    """The `amount` field of a message: dollars and cents as text, 1840 becomes 18.40."""
    return f"{cents // 100}.{cents % 100:02d}"
