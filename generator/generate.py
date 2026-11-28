"""Build the fixed stream: every transaction of Marigold Pay's Friday lunchtime.

Two things are made here, and they are kept apart on purpose.

1. **What really happened**: a list of transactions, each with the moment it really happened.
   The answer key is worked out from this list (truth.py), by code that shares nothing
   with any pipeline.
2. **What the phones send**: one message per transaction, in the order the phones manage to
   send them. A pipeline sees only this.

The same seed gives the same stream, every time, on every computer.
"""

import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache

from generator import planted
from generator.catalog import (
    ALERT_WINDOW,
    AMOUNT_RANGE,
    MERCHANTS,
    MINUTES,
    SEED,
    STREAM_START,
    TOP_UP_AMOUNTS,
    WALLETS,
    amount_text,
    rate_per_minute,
    time_text,
)

FIELDS = (
    "transaction_id", "wallet_id", "kind", "amount",
    "merchant_id", "merchant_category", "event_time", "sent_time",
)  # fmt: skip

# No random wallet may come near the risk team's limit: the only alert is the hand-chosen one.
RANDOM_SPEND_CAP_CENTS = 12000
MIN_GAP = timedelta(seconds=20)  # one random wallet never does two things inside 20 seconds


@dataclass(frozen=True)
class Transaction:
    """One thing a customer did, as it really happened."""

    transaction_id: str
    wallet_id: str
    kind: str  # top_up, payment or refund
    amount_cents: int  # always above zero. The kind says which way the money moves
    merchant_id: str  # empty for a top-up
    merchant_category: str  # empty for a top-up
    happened_at: datetime  # the true moment. No pipeline ever sees this
    event_time: datetime  # what the phone's clock said. Almost always the same as happened_at
    sent_time: datetime  # when the phone managed to send it

    @property
    def balance_change_cents(self) -> int:
        return -self.amount_cents if self.kind == "payment" else self.amount_cents

    def message(self) -> dict:
        """What the phone sends: eight fields, all text."""
        return {
            "transaction_id": self.transaction_id,
            "wallet_id": self.wallet_id,
            "kind": self.kind,
            "amount": amount_text(self.amount_cents),
            "merchant_id": self.merchant_id,
            "merchant_category": self.merchant_category,
            "event_time": time_text(self.event_time),
            "sent_time": time_text(self.sent_time),
        }

    def line(self) -> str:
        """The message as one line of JSON, as it travels."""
        return json.dumps(self.message())


def _random_part(rng: random.Random) -> list[dict]:
    """The 113 wallets that are not hand-chosen: who does what, minute by minute."""
    wallets = [w for w in WALLETS if w not in planted.HAND_CHOSEN_WALLETS]
    merchants = sorted(MERCHANTS)
    balance = dict.fromkeys(wallets, 0)
    last_seen: dict[str, datetime] = {}
    payments: dict[str, list[dict]] = {w: [] for w in wallets}
    refunded: set[int] = set()
    rows: list[dict] = []

    def spent_lately(wallet: str, now: datetime) -> int:
        return sum(p["cents"] for p in payments[wallet] if now - p["at"] < ALERT_WINDOW)

    for n in range(MINUTES):
        minute = STREAM_START + timedelta(minutes=n)
        count = rate_per_minute(minute)
        if count:
            count += rng.choice((-2, -1, 0, 0, 1, 2))
        # A normal phone sends in under a second. No second is later than :58.9, so in this
        # stream a normal send never crosses the end of a minute. Only hand-chosen phones are late.
        moments = sorted(
            minute + timedelta(milliseconds=rng.randrange(0, 58900)) for _ in range(count)
        )
        for now in moments:
            free = [w for w in wallets if w not in last_seen or now - last_seen[w] >= MIN_GAP]
            active = [w for w in free if balance[w] >= 300]
            wallet = rng.choice(active) if active and rng.random() < 0.72 else rng.choice(free)
            row = None
            if balance[wallet] >= 300 and rng.random() >= 0.03:
                old = [
                    p for p in payments[wallet]
                    if id(p) not in refunded and now - p["at"] > timedelta(minutes=2)
                ]  # fmt: skip
                if old and rng.random() < 0.05:
                    back = rng.choice(old)
                    refunded.add(id(back))
                    row = {"wallet": wallet, "kind": "refund", "cents": back["cents"], "merchant": back["merchant"], "at": now}
                else:
                    merchant = rng.choice(merchants)
                    low, high = AMOUNT_RANGE[MERCHANTS[merchant][1]]
                    room = min(high, balance[wallet], RANDOM_SPEND_CAP_CENTS - spent_lately(wallet, now))
                    if room >= low:
                        row = {"wallet": wallet, "kind": "payment", "cents": rng.randint(low, room), "merchant": merchant, "at": now}
                        payments[wallet].append(row)
            if row is None:
                row = {"wallet": wallet, "kind": "top_up", "cents": rng.choice(TOP_UP_AMOUNTS), "at": now}
            balance[wallet] += row["cents"] if row["kind"] != "payment" else -row["cents"]
            last_seen[wallet] = now
            rows.append(row)
    return rows


@lru_cache(maxsize=1)
def transactions() -> tuple[Transaction, ...]:
    """Everything that really happened, in the order it happened."""
    rng = random.Random(SEED)
    rows = _random_part(rng) + [dict(row) for row in planted.HAND_CHOSEN]
    rows.sort(key=lambda r: (r["at"], r["wallet"]))
    counter: dict[str, int] = {}
    out = []
    for row in rows:
        counter[row["wallet"]] = counter.get(row["wallet"], 0) + 1
        merchant = row.get("merchant", "")
        delay = timedelta(milliseconds=rng.randrange(150, 900))
        out.append(
            Transaction(
                # The phone makes the id: its wallet, and its own running number.
                transaction_id=f"{row['wallet']}-{counter[row['wallet']]:04d}",
                wallet_id=row["wallet"],
                kind=row["kind"],
                amount_cents=row["cents"],
                merchant_id=merchant,
                merchant_category=MERCHANTS[merchant][1] if merchant else "",
                happened_at=row["at"],
                event_time=row["at"] + timedelta(hours=row.get("clock_ahead_hours", 0)),
                sent_time=row.get("sent", row["at"] + delay),
            )
        )
    return tuple(out)


@lru_cache(maxsize=1)
def messages() -> tuple[Transaction, ...]:
    """The same transactions, in the order the phones send them. This is the fixed stream."""
    return tuple(sorted(transactions(), key=lambda t: (t.sent_time, t.transaction_id)))


def lines() -> list[str]:
    """The fixed stream as lines of JSON."""
    return [t.line() for t in messages()]
