"""The answer key, worked out from what really happened.

This file shares no code with any pipeline. It reads the list of transactions and adds up,
the slow and simple way. A transaction belongs to the minute it really happened in, whatever
the phone's clock said and whenever the phone managed to send it.
"""

from generator.catalog import ALERT_LIMIT_CENTS, ALERT_WINDOW, minute_text, time_text
from generator.generate import Transaction


def money_per_minute(transactions) -> dict[tuple[str, str], dict]:
    """Payments only: how many, and how much, per minute and merchant category."""
    cells: dict[tuple[str, str], dict] = {}
    for t in transactions:
        if t.kind != "payment":
            continue
        cell = cells.setdefault(
            (minute_text(t.happened_at), t.merchant_category), {"payments": 0, "amount_cents": 0}
        )
        cell["payments"] += 1
        cell["amount_cents"] += t.amount_cents
    return dict(sorted(cells.items()))


def wallet_balance(transactions) -> dict[str, dict]:
    """Every wallet at the end: its balance, and how many transactions made it."""
    wallets: dict[str, dict] = {}
    for t in transactions:
        wallet = wallets.setdefault(t.wallet_id, {"balance_cents": 0, "transactions": 0})
        wallet["balance_cents"] += t.balance_change_cents
        wallet["transactions"] += 1
    return dict(sorted(wallets.items()))


def lowest_balance(transactions) -> dict[str, int]:
    """The lowest balance each wallet ever had, in the true order. It is never below zero."""
    now: dict[str, int] = {}
    lowest: dict[str, int] = {}
    for t in sorted(transactions, key=lambda t: (t.happened_at, t.transaction_id)):
        now[t.wallet_id] = now.get(t.wallet_id, 0) + t.balance_change_cents
        lowest[t.wallet_id] = min(lowest.get(t.wallet_id, 0), now[t.wallet_id])
    return lowest


def spend_alerts(transactions) -> list[dict]:
    """A wallet that pays more than the limit inside five minutes. Told once, when it crosses."""
    alerts = []
    by_wallet: dict[str, list[Transaction]] = {}
    for t in sorted(transactions, key=lambda t: t.happened_at):
        if t.kind == "payment":
            by_wallet.setdefault(t.wallet_id, []).append(t)
    for wallet, payments in sorted(by_wallet.items()):
        over = False
        for i, last in enumerate(payments):
            window = [p for p in payments[: i + 1] if last.happened_at - p.happened_at < ALERT_WINDOW]
            spent = sum(p.amount_cents for p in window)
            if spent > ALERT_LIMIT_CENTS and not over:
                alerts.append(
                    {
                        "wallet_id": wallet,
                        "at": time_text(last.happened_at),
                        "spent_cents": spent,
                        "since": time_text(window[0].happened_at),
                        "transactions": [p.transaction_id for p in window],
                    }
                )
            over = spent > ALERT_LIMIT_CENTS
    return alerts
