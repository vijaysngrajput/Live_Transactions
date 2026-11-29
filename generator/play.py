"""Play the fixed stream: at real speed, faster, or at a set number per second.

A pipeline never imports the transactions. It is handed lines of JSON, one per message,
by one of the three functions here.

    in_order()            every message at once, in the order it was sent. For a run that
                          must give the same numbers every time.
    at_speed(speed)       the same messages, each at its own moment. speed=1 is real time:
                          the 90 minutes of the stream take 90 minutes. speed=60 takes 90 seconds.
    at_rate(per_second)   for load. The stream is repeated with new ids, at a steady rate.
"""

import json
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta

from generator import planted
from generator.catalog import STREAM_START
from generator.generate import Transaction, messages


@dataclass(frozen=True)
class Sent:
    """One message as the phone sends it: some text, and when. The text may be broken."""

    sent_time: datetime
    wallet_id: str  # the phone knows its own wallet, even when the text is cut off
    transaction_id: str
    text: str
    kind: str  # top_up, payment or refund
    extra: str = ""  # "resend" or "broken" for a planted message. Empty for a normal one


def resent() -> Transaction:
    """The payment the app sends a second time."""
    return next(t for t in messages() if t.kind == "payment" and t.sent_time >= planted.RESEND_AFTER)


def broken() -> Transaction:
    """The payment whose message is cut off."""
    return next(t for t in messages() if t.kind == "payment" and t.sent_time >= planted.BROKEN_AFTER)


def shaped(t: Transaction, extras: tuple[str, ...] = ()) -> str:
    """The message as the app sends it, in the shape of the app's version at that moment."""
    if not {"new_field", "renamed", "cents"} & set(extras):
        return t.line()  # byte for byte the line of milestones 1 to 3
    message = t.message()
    if "new_field" in extras and t.sent_time >= planted.NEW_FIELD_FROM:
        message[planted.NEW_FIELD[0]] = planted.NEW_FIELD[1]
    if t.sent_time >= planted.IN_CENTS_FROM:
        if "renamed" in extras:
            del message["amount"]
            message["amount_cents"] = t.amount_cents
        elif "cents" in extras:
            message["amount"] = str(t.amount_cents)
    return json.dumps(message)


def stream(extras: tuple[str, ...] = ("resend",)) -> list[Sent]:
    """The fixed stream as the phones really send it, from milestone 2 on.

    extras: "resend" adds the second try of one payment, with the same transaction_id.
            "broken" cuts one message off in the middle, so it is not valid JSON.
            "new_field" (milestone 4): from 12:30 every message has one more field.
            "renamed" (milestone 4): from 12:35 `amount` is renamed `amount_cents`, in cents.
            "cents" (milestone 4): from 12:35 `amount` keeps its name, and holds cents.
    """
    out = []
    for t in messages():
        text, extra = shaped(t, extras), ""
        if "broken" in extras and t is broken():
            text, extra = text[: planted.BROKEN_KEEPS_CHARACTERS], "broken"
        out.append(Sent(t.sent_time, t.wallet_id, t.transaction_id, text, t.kind, extra))
        if "resend" in extras and t is resent():
            again = t.sent_time + timedelta(seconds=planted.RESEND_DELAY_SECONDS)
            message = {**json.loads(shaped(t, extras)), "sent_time": again.strftime("%Y-%m-%dT%H:%M:%S.") + f"{again.microsecond // 1000:03d}"}
            out.append(Sent(again, t.wallet_id, t.transaction_id, json.dumps(message), t.kind, "resend"))
    return sorted(out, key=lambda m: (m.sent_time, m.transaction_id))


def in_order(start: datetime | None = None, end: datetime | None = None) -> list[Transaction]:
    """The messages sent from `start` up to, and not including, `end`."""
    return [
        t for t in messages()
        if (start is None or t.sent_time >= start) and (end is None or t.sent_time < end)
    ]  # fmt: skip


def at_speed(
    speed: float = 1.0,
    start: datetime | None = None,
    end: datetime | None = None,
    sleep=time.sleep,
    clock=time.monotonic,
) -> Iterator[Transaction]:
    """Give each message at its own moment. The stream's clock runs `speed` times faster than yours."""
    first = start or STREAM_START
    began = clock()
    for t in in_order(start, end):
        wait = (t.sent_time - first).total_seconds() / speed - (clock() - began)
        if wait > 0:
            sleep(wait)
        yield t


def at_rate(
    per_second: float, seconds: float, sleep=time.sleep, clock=time.monotonic
) -> Iterator[str]:
    """Lines of JSON at a steady rate, for load. Every line has an id that was never used before."""
    stream = messages()
    total = int(per_second * seconds)
    began = clock()
    for n in range(total):
        message = stream[n % len(stream)].message()
        message["transaction_id"] = f"{message['transaction_id']}-L{n // len(stream):03d}"
        wait = n / per_second - (clock() - began)
        if wait > 0.002:
            sleep(wait)
        yield json.dumps(message)
