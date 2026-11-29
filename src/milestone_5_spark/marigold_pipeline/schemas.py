"""The shape of a message, written down: three versions of one Avro schema, and the data contract.

A schema says which fields a message has, their types, and a default for a field that may be
missing. The registry keeps every version under one subject, and refuses a version that could
not read the messages written before it (backward compatibility).

    v1   the eight fields of milestones 1 to 3
    v2   v1, and `channel`, with a default. The app's release of 12:30. Accepted
    v3   v2, with `amount` renamed `amount_cents`, a whole number of cents, and no default.
         The app's release of 12:35. Refused: a v3 reader could not read a v1 or v2 message

A schema checks shape and type. It cannot tell "18.40" from "1840": both are text. The data
contract is the agreement between the app team and the data team, of which the schema is one
part. Its rules say what a value means.
"""

import json
import re

STRING_FIELDS = (
    "transaction_id",
    "wallet_id",
    "kind",
    "amount",
    "merchant_id",
    "merchant_category",
    "event_time",
    "sent_time",
)
DOC = {
    "transaction_id": "Made by the phone. The same for every try of one transaction: the dedup key.",
    "amount": "Dollars, as text, with exactly two places: 18.40. See the data contract.",
    "event_time": "What the phone's clock said when it happened.",
    "sent_time": "When the phone managed to send it.",
}


def _field(name: str) -> dict:
    field = {"name": name, "type": "string"}
    if name in DOC:
        field["doc"] = DOC[name]
    return field


V1 = {
    "type": "record",
    "name": "Transaction",
    "namespace": "pay.marigold",
    "doc": "One thing a customer did with their wallet: a top-up, a payment or a refund.",
    "fields": [_field(n) for n in STRING_FIELDS],
}
V2 = {
    **V1,
    "fields": V1["fields"]
    + [
        {
            "name": "channel",
            "type": "string",
            "default": "unknown",
            "doc": "Where the customer tapped. New in v2.",
        }
    ],
}
V3 = {
    **V2,
    "fields": [f for f in V2["fields"] if f["name"] != "amount"]
    + [{"name": "amount_cents", "type": "long", "doc": "Whole cents. Replaces amount."}],
}
VERSIONS = {1: V1, 2: V2, 3: V3}


def text(version: int) -> str:
    return json.dumps(VERSIONS[version])


# ---- The data contract ----

KINDS = ("top_up", "payment", "refund")
DOLLARS = re.compile(r"^\d+\.\d{2}$")

CONTRACT = [
    (
        "transaction_id, wallet_id, event_time and sent_time are never empty",
        lambda e: all(e.get(f) for f in ("transaction_id", "wallet_id", "event_time", "sent_time")),
    ),
    ("kind is top_up, payment or refund", lambda e: e.get("kind") in KINDS),
    (
        "amount must be dollars with two places, such as 18.40",
        lambda e: (
            bool(DOLLARS.match(str(e.get("amount", ""))))
            and int(str(e["amount"]).replace(".", "")) > 0
        ),
    ),
    (
        "a payment names its merchant category",
        lambda e: e.get("kind") != "payment" or bool(e.get("merchant_category")),
    ),
]


# From milestone 5: time matters, so a clock that is wrong matters. A phone cannot send something
# before it happens. An event_time more than a minute after its own sent_time is a wrong clock.
CLOCK_RULE = "an event cannot happen after it was sent: the phone's clock is wrong"


def broken_rule(event: dict) -> str:
    """The first rule of the contract this event breaks, or "" if it keeps them all."""
    for rule, holds in CONTRACT:
        if not holds(event):
            return "contract: " + rule
    return ""
