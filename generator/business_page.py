"""Build the numbers shown on understand_business/marigold_pay.html.

The page must never show a number typed by hand. This script reads the fixed stream and the
answer key, and writes what it finds into the page's one data block.

    uv run python -m generator.business_page          write the page's data
    uv run python -m generator.business_page --check  fail if the page is out of date
"""

import json
import re
import sys
from pathlib import Path

from generator import cases, planted, truth
from generator.catalog import (
    ALERT_LIMIT_CENTS,
    MERCHANTS,
    minute_text,
    money,
    time_text,
)
from generator.generate import transactions

PAGE = Path(__file__).resolve().parent.parent / "understand_business" / "marigold_pay.html"
MARKER = re.compile(
    r'(<script type="application/json" id="page-data">)(.*?)(</script>)', flags=re.DOTALL
)

FOLLOWED = "W044-0002"  # the first of two coffees
QUESTION = "How much money moved in the last minute, how old is that number, and can I trust it?"

# The five boxes of the pipeline. The same names, in the same order, on every page of the project.
STAGES = [
    {"id": "phones", "name": "Phones", "role": "generator", "sub": "where a payment happens"},
    {"id": "transport", "name": "Transport", "role": "carries", "sub": "moves the message"},
    {"id": "processor", "name": "Processor", "role": "adds up", "sub": "keeps the sums"},
    {"id": "store", "name": "Store", "role": "serves", "sub": "holds small tables"},
    {"id": "dashboard", "name": "Dashboard", "role": "shows", "sub": "what people read"},
]

FIELD_MEANING = {
    "transaction_id": "Made by the phone: the wallet, and the phone's own running number. The same id is sent again when the app tries again",
    "wallet_id": "The customer's wallet",
    "kind": "top_up, payment or refund",
    "amount": "Money, in dollars and cents. Always above zero. The kind says which way it moves",
    "merchant_id": "The shop. Empty for a top-up",
    "merchant_category": "The kind of shop. Empty for a top-up",
    "event_time": "When it happened, on the phone's clock",
    "sent_time": "When the phone managed to send it",
}


def clock(moment) -> str:
    return moment.strftime("%H:%M:%S")


def seconds(delta) -> str:
    whole = int(delta.total_seconds())
    return f"{whole // 60} min {whole % 60} s" if whole >= 60 else f"{delta.total_seconds():.3f} seconds"


def build() -> dict:
    everything = transactions()
    by_id = {t.transaction_id: t for t in everything}
    key_minutes = truth.money_per_minute(everything)
    key_wallets = truth.wallet_balance(everything)
    planted_cases = cases.build()
    case = {c["case"]: c for c in planted_cases["cases"]}

    # ---- The payment we follow
    pay = by_id[FOLLOWED]
    shop = MERCHANTS[pay.merchant_id][0]
    message = pay.message()
    minute = minute_text(pay.happened_at)
    cell = (minute, pay.merchant_category)
    same_cell = sorted(
        (t for t in everything
         if t.kind == "payment" and (minute_text(t.happened_at), t.merchant_category) == cell),
        key=lambda t: t.happened_at,
    )  # fmt: skip
    before = [t for t in same_cell if t.happened_at < pay.happened_at]
    cell_before = {"payments": len(before), "amount_cents": sum(t.amount_cents for t in before)}
    cell_after = {
        "payments": cell_before["payments"] + 1,
        "amount_cents": cell_before["amount_cents"] + pay.amount_cents,
    }
    cell_end = key_minutes[cell]
    wallet_rows = [t for t in everything if t.wallet_id == pay.wallet_id]
    earlier = [t for t in wallet_rows if t.happened_at < pay.happened_at]
    wallet_before = sum(t.balance_change_cents for t in earlier)
    wallet_after = wallet_before + pay.balance_change_cents
    wallet_end = key_wallets[pay.wallet_id]
    top_up = earlier[-1]
    delay = pay.sent_time - pay.event_time
    hhmm = minute[-5:]


    steps = [
        {
            "stage": "phones",
            "title": "A customer taps the phone",
            "when": clock(pay.happened_at),
            "what": f"A customer buys a coffee at {shop}, a cafe. The coffee costs {money(pay.amount_cents)}. "
            f"They hold the phone to the reader on the counter. The payment is made. "
            f"The customer added {money(top_up.amount_cents)} to the wallet at {clock(top_up.happened_at)}, so there is enough money.",
            "number": f"Before the tap: wallet {pay.wallet_id} holds {money(wallet_before)}. "
            f"The minute {hhmm} has {cell_before['payments']} cafe payments so far, {money(cell_before['amount_cents'])}.",
        },
        {
            "stage": "phones",
            "title": "The phone writes a message",
            "when": clock(pay.happened_at),
            "what": "The phone writes down what happened, as one small message with eight fields. "
            "This message is all that the rest of the company will ever know about the coffee.",
            "show": {
                "columns": ["field", "value"],
                "rows": [[name, value or "(empty)"] for name, value in message.items() if name != "sent_time"]
                + [["sent_time", "(not sent yet)"]],
            },
            "number": "Nothing has changed yet. The message is still inside the phone.",
        },
        {
            "stage": "phones",
            "title": "The phone sends it",
            "when": time_text(pay.sent_time)[11:],
            "what": f"The phone has a signal, so it sends the message at once. It leaves {seconds(delay)} after the tap. "
            "So the message has two times: when it happened, and when it was sent.",
            "show": {
                "columns": ["field", "value"],
                "rows": [["event_time", message["event_time"]], ["sent_time", message["sent_time"]]],
                "mark": [1, 1],
            },
            "note": "A phone with no signal keeps the payment and sends it later. In this stream one phone sends three payments four minutes late.",
            "number": "Nothing has changed yet. The message is on its way.",
        },
        {
            "stage": "transport",
            "title": "The message is carried",
            "when": time_text(pay.sent_time)[11:],
            "what": "Something must carry the message from the phone to the program that adds up. That is the transport. "
            "It has one job: keep the message safe until it has been read. "
            "In milestone 1 the transport is a file. From milestone 2 it is a tool made for this job.",
            "show": {"columns": ["one message, as it travels"], "rows": [[pay.line()]]},
            "note": "If the transport loses the message, the coffee is paid for and nobody at the company knows.",
            "number": "Nothing has changed yet. The message is waiting to be read.",
        },
        {
            "stage": "processor",
            "title": "It is added up, in two places",
            "when": clock(pay.sent_time),
            "what": "A program reads the message and adds it to two sums. "
            f"One sum is for the minute and the kind of shop: {hhmm}, cafe. The other is for the wallet. "
            "This program is the processor. It does simple maths, and it must do it exactly once for every message.",
            "show": {
                "columns": ["sum", "before", "this message", "after"],
                "rows": [
                    [f"{hhmm} cafe, payments", str(cell_before["payments"]), "+1", str(cell_after["payments"])],
                    [f"{hhmm} cafe, money", money(cell_before["amount_cents"]), f"+{money(pay.amount_cents)}", money(cell_after["amount_cents"])],
                    [f"wallet {pay.wallet_id}", money(wallet_before), f"-{money(pay.amount_cents)}", money(wallet_after)],
                ],
            },
            "number": f"{hhmm} cafe: {cell_after['payments']} payments, {money(cell_after['amount_cents'])}. "
            f"Wallet {pay.wallet_id}: {money(wallet_after)}.",
        },
        {
            "stage": "store",
            "title": "Two small rows are kept",
            "when": clock(pay.sent_time),
            "what": "The processor writes the two sums into a store: a database that a dashboard can read. "
            "It keeps one row for each minute and kind of shop, and one row for each wallet. "
            "It does not keep the single messages. Money is kept in whole cents.",
            "show": {
                "columns": ["table", "row"],
                "rows": [
                    ["money_per_minute", f"{minute} · cafe · {cell_after['payments']} · {cell_after['amount_cents']}"],
                    ["wallet_balance", f"{pay.wallet_id} · {wallet_after} · {len(earlier) + 1}"],
                ],
            },
            "tables": ["money_per_minute", "wallet_balance"],
            "number": f"{hhmm} cafe: {cell_after['payments']} payments, {money(cell_after['amount_cents'])}. "
            f"Wallet {pay.wallet_id}: {money(wallet_after)}.",
        },
        {
            "stage": "dashboard",
            "title": "A person reads the number",
            "when": f"{hhmm} and after",
            "what": f"The dashboard shows the rows of the store. The payments lead sees the cafe line of {hhmm} go up by one coffee. "
            f"The customer opens the app and sees {money(wallet_after)}. "
            f"35 seconds later the same customer buys a second coffee, and the same road is walked again.",
            "show": {
                "columns": ["at the end, the answer key says", "value"],
                "rows": [
                    [f"{hhmm} cafe, payments", str(cell_end["payments"])],
                    [f"{hhmm} cafe, money", money(cell_end["amount_cents"])],
                    [f"wallet {pay.wallet_id}, balance", money(wallet_end["balance_cents"])],
                    [f"wallet {pay.wallet_id}, transactions", str(wallet_end["transactions"])],
                ],
            },
            "number": f"When the minute is over: {hhmm} cafe has {cell_end['payments']} payments, {money(cell_end['amount_cents'])}. "
            f"At 13:00 wallet {pay.wallet_id} holds {money(wallet_end['balance_cents'])}.",
        },
        {
            "stage": "dashboard",
            "title": "What must be true for that number to be right",
            "when": "always",
            "what": "Three things. The coffee is counted, so it is not lost. It is counted once, not twice. "
            f"And it is counted in {hhmm}, the minute it happened in. "
            "On a quiet day all three are easy. This project is about the other days: "
            "a program stops, a message arrives twice, a phone has no signal.",
            "number": "Not lost. Not counted twice. In its own minute. The whole project counts these three, milestone by milestone, down to zero.",
        },
    ]
    for step in steps:
        step.setdefault("show", None)
        step.setdefault("note", "")
        step.setdefault("tables", [])

    # ---- Three kinds of event
    refund = next(t for t in everything if t.kind == "refund")
    kinds = [
        {"kind": "top_up", "name": "Top-up", "what": "The customer adds money to the wallet.",
         "balance": "The balance goes up.", "shop": "No shop: the two merchant fields are empty.",
         "example": f"{top_up.transaction_id}: +{money(top_up.amount_cents)}"},
        {"kind": "payment", "name": "Payment", "what": "The customer pays in a shop by tapping the phone.",
         "balance": "The balance goes down.", "shop": "The shop and its kind are in the message.",
         "example": f"{pay.transaction_id}: -{money(pay.amount_cents)} at {shop}"},
        {"kind": "refund", "name": "Refund", "what": "A shop gives money back for an earlier payment.",
         "balance": "The balance goes up.", "shop": "The shop that gives the money back.",
         "example": f"{refund.transaction_id}: +{money(refund.amount_cents)} from {MERCHANTS[refund.merchant_id][0]}"},
    ]  # fmt: skip
    counts = {k: sum(1 for t in everything if t.kind == k) for k in ("top_up", "payment", "refund")}
    for kind in kinds:
        kind["in_the_stream"] = counts[kind["kind"]]

    fields = [
        {"field": name, "meaning": FIELD_MEANING[name], "example": value or "(empty)"}
        for name, value in message.items()
    ]

    # ---- Three groups, and what a wrong number does to each
    stop = case[1]
    lost_payments = [e for e in stop["events"] if e["kind"] == "payment"]
    lost_cafe = [e for e in lost_payments if e["merchant_category"] == "cafe"]
    cafe_right = next(r for r in stop["wrong_minutes"] if r["merchant_category"] == "cafe")
    cafe_wrong_cents = cafe_right["right_amount_cents"] - sum(e["amount_cents"] for e in lost_cafe)
    stop_minute = cafe_right["minute"][-5:]

    crash = case[2]
    twice = next(e for e in crash["events"] if e["kind"] == "payment")
    twice_wallet = next(
        w for w in crash["wrong_wallets_when_doubled"] if w["wallet_id"] == twice["transaction_id"][:4]
    )

    alert = planted_cases["the_one_true_alert"]
    alert_payments = [by_id[i] for i in alert["transactions"]]
    alert_span = alert_payments[-1].happened_at - alert_payments[0].happened_at
    near = [t for t in everything if t.wallet_id == planted.NEAR_MISS and t.kind == "payment"][:3]
    near_cents = sum(t.amount_cents for t in near)
    near_span = near[-1].happened_at - near[0].happened_at

    groups = [
        {
            "id": "payments_lead",
            "name": "The payments lead on call",
            "reads": "money_per_minute",
            "sees": "Money paid in shops, minute by minute, for each kind of shop.",
            "decides": "Is something broken right now? A drop means shops cannot take payments.",
            "hurt": "A number that is late or wrong sends them after a fault that is not there, or hides one that is.",
            "example_title": f"A program is stopped for ten seconds at {stop_minute}",
            "example": f"{len(stop['events'])} transactions are sent in those ten seconds, and all {len(stop['events'])} are lost. "
            f"{len(lost_cafe)} of them are cafe payments. The dashboard shows a drop. No shop had a problem.",
            "rows": [
                {"label": f"{stop_minute} cafe, payments", "right": str(cafe_right["right_payments"]),
                 "wrong": str(cafe_right["right_payments"] - len(lost_cafe))},
                {"label": f"{stop_minute} cafe, money", "right": money(cafe_right["right_amount_cents"]),
                 "wrong": money(cafe_wrong_cents)},
            ],  # fmt: skip
        },
        {
            "id": "customers",
            "name": "Customers",
            "reads": "wallet_balance",
            "sees": "The balance of their own wallet, in the app.",
            "decides": "Can I pay for this? Did my top-up arrive?",
            "hurt": "A payment counted twice is money that seems to vanish.",
            "example_title": f"One payment of {money(twice['amount_cents'])} is counted twice",
            "example": f"Wallet {twice_wallet['wallet_id']} pays {money(twice['amount_cents'])} at a pharmacy at {twice['happened_at'][11:19]}. "
            "A program crashes at the wrong moment, starts again, and counts the payment a second time. "
            "The customer paid once. The app shows a balance below zero.",
            "rows": [
                {"label": f"wallet {twice_wallet['wallet_id']}, balance at 13:00",
                 "right": money(twice_wallet["right_balance_cents"]),
                 "wrong": money(twice_wallet["wrong_balance_cents"])},
            ],  # fmt: skip
        },
        {
            "id": "risk_team",
            "name": "The risk team",
            "reads": "spend_alerts",
            "sees": f"A wallet that pays more than {money(ALERT_LIMIT_CENTS)} inside five minutes.",
            "decides": "Is this phone stolen? Do we stop the next payment?",
            "hurt": "An alert that comes a minute late is too late to stop the next payment. A false alert blocks an honest customer.",
            "example_title": "One wallet must raise an alert, and one must not",
            "example": f"Wallet {alert['wallet_id']} pays {money(alert['spent_cents'])} in {len(alert_payments)} payments inside {seconds(alert_span)}. "
            f"The alert is due at {alert['at'][11:19]}, with the third payment. "
            f"Wallet {planted.NEAR_MISS} pays {money(near_cents)} in {len(near)} payments inside {seconds(near_span)}. "
            f"That is {money(ALERT_LIMIT_CENTS - near_cents)} under the limit: no alert.",
            "rows": [
                {"label": f"wallet {alert['wallet_id']}: {money(alert['spent_cents'])}", "right": "alert", "wrong": "no alert, or late"},
                {"label": f"wallet {planted.NEAR_MISS}: {money(near_cents)}", "right": "no alert", "wrong": "alert"},
            ],
        },
    ]

    outputs = [
        {"table": "money_per_minute", "what": "How many payments, and how much money, per minute and kind of shop",
         "one_row": f"{minute} · cafe · {cell_end['payments']} payments · {money(cell_end['amount_cents'])}",
         "read_by": "The payments lead on call"},
        {"table": "wallet_balance", "what": "The running balance of every wallet",
         "one_row": f"{pay.wallet_id} · {money(wallet_end['balance_cents'])} · {wallet_end['transactions']} transactions",
         "read_by": "Customers"},
        {"table": "spend_alerts", "what": f"A wallet that pays more than {money(ALERT_LIMIT_CENTS)} inside five minutes",
         "one_row": f"{alert['wallet_id']} · {alert['at'][11:19]} · {money(alert['spent_cents'])}",
         "read_by": "The risk team"},
    ]  # fmt: skip

    return {
        "business": "Marigold Pay",
        "day": "Friday 27 November 2026, 11:30 to 13:00",
        "numbers": {
            "transactions": f"{len(everything):,}",
            "wallets": len(key_wallets),
            "merchants": len(MERCHANTS),
            "paid": money(sum(c["amount_cents"] for c in key_minutes.values())),
        },
        "followed": {
            "transaction_id": pay.transaction_id,
            "wallet_id": pay.wallet_id,
            "amount": money(pay.amount_cents),
            "shop": shop,
            "at": clock(pay.happened_at),
        },
        "stages": STAGES,
        "steps": steps,
        "kinds": kinds,
        "fields": fields,
        "groups": groups,
        "outputs": outputs,
        "question": QUESTION,
        "question_parts": [
            {"part": "How much money moved in the last minute", "name": "The number", "factor": "Correct",
             "meaning": "The dashboard equals the answer key. Nothing lost, nothing counted twice, nothing in the wrong minute."},
            {"part": "how old is that number", "name": "Its age", "factor": "Fresh",
             "meaning": "The seconds from the tap to the row a person can read."},
            {"part": "and can I trust it", "name": "The trust", "factor": "Survives",
             "meaning": "The number is still right after a part of the pipeline was stopped."},
        ],  # fmt: skip
        "not_wrong": [
            {"id": c["id"], "name": c["name"], "see": c["what_you_see"], "why": c["why_it_is_right"],
             "must": c["what_a_pipeline_must_do"]}
            for c in planted_cases["looks_wrong_and_is_not"]
        ],  # fmt: skip
    }


def page_data() -> dict:
    """The data block as it is in the page file now."""
    return json.loads(MARKER.search(PAGE.read_text(encoding="utf-8")).group(2))


def _block(data: dict) -> str:
    # "</" must not appear inside a script block.
    return "\n" + json.dumps(data, indent=1).replace("</", "<\\/") + "\n"


def write() -> None:
    html = PAGE.read_text(encoding="utf-8")
    block = _block(build())
    PAGE.write_text(MARKER.sub(lambda m: m.group(1) + block + m.group(3), html, count=1), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if "--check" in argv:
        if page_data() != build():
            print("marigold_pay.html is out of date. Run: uv run python -m generator.business_page")
            return 1
        print("marigold_pay.html is up to date.")
        return 0
    write()
    print(f"Wrote the data of {PAGE.relative_to(PAGE.parents[1])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
