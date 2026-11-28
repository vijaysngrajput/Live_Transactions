"""Hold the dashboard's tables against the answer key, and count what is wrong.

The compare script reads only what the dashboard reads: two small tables that are already
added up. It cannot see single transactions. So it counts places.

**In wallet_balance**, wallet by wallet, it compares how many transactions were counted:

    lost      the wallet has fewer transactions than the answer key
    doubled   the wallet has more

**In money_per_minute**, minute by minute and category by category, it compares how many
payments were counted. A payment missing from one minute and an extra payment in another
minute are one payment in the **wrong minute**. A missing payment with no extra one is lost.
An extra payment with no missing one is doubled.

The three numbers it reports are the larger of the two tables.

One limit, said plainly. If a run both loses and doubles payments, a lost one and a doubled
one can look like one payment in the wrong minute. The wallets still show both, and the
script says so. A test proves the counts on every drill of this project.
"""

import json
from pathlib import Path

ANSWER_KEY = Path(__file__).resolve().parent.parent / "answer_key" / "answer_key.json"


def load_key(path: Path = ANSWER_KEY) -> dict:
    """The answer key file, as the same two dictionaries a store is read into."""
    key = json.loads(Path(path).read_text())
    return {
        "money_per_minute": {
            (row["minute"], row["merchant_category"]): {
                "payments": row["payments"], "amount_cents": row["amount_cents"],
            }
            for row in key["money_per_minute"]
        },  # fmt: skip
        "wallet_balance": {
            row["wallet_id"]: {
                "balance_cents": row["balance_cents"], "transactions": row["transactions"],
            }
            for row in key["wallet_balance"]
        },  # fmt: skip
    }


def money(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def compare(tables: dict, key: dict | None = None) -> dict:
    """Count what differs between the dashboard's tables and the answer key."""
    key = key or load_key()
    nothing = {"payments": 0, "amount_cents": 0}

    # ---- money_per_minute: payments, per minute and merchant category
    got_minutes, key_minutes = tables["money_per_minute"], key["money_per_minute"]
    missing = extra = wrong_amount = equal_cells = 0
    minute_rows = []
    for cell in sorted(set(got_minutes) | set(key_minutes)):
        got, right = got_minutes.get(cell, nothing), key_minutes.get(cell, nothing)
        if got == right:
            equal_cells += 1
            continue
        missing += max(0, right["payments"] - got["payments"])
        extra += max(0, got["payments"] - right["payments"])
        wrong_amount += got["payments"] == right["payments"]
        minute_rows.append({"minute": cell[0], "merchant_category": cell[1], "key": right, "dashboard": got})
    wrong_minute = min(missing, extra)

    # ---- wallet_balance: every transaction, per wallet
    got_wallets, key_wallets = tables["wallet_balance"], key["wallet_balance"]
    none = {"balance_cents": 0, "transactions": 0}
    lost = doubled = wrong_balance = equal_wallets = 0
    wallet_rows = []
    for wallet in sorted(set(got_wallets) | set(key_wallets)):
        got, right = got_wallets.get(wallet, none), key_wallets.get(wallet, none)
        if got == right:
            equal_wallets += 1
            continue
        lost += max(0, right["transactions"] - got["transactions"])
        doubled += max(0, got["transactions"] - right["transactions"])
        wrong_balance += got["transactions"] == right["transactions"]
        wallet_rows.append({"wallet_id": wallet, "key": right, "dashboard": got})

    minutes = {
        "cells": len(key_minutes),
        "equal": equal_cells,
        "differ": len(minute_rows),
        "lost": missing - wrong_minute,
        "doubled": extra - wrong_minute,
        "wrong_minute": wrong_minute,
        "right_count_wrong_amount": wrong_amount,
        "rows": minute_rows,
    }
    wallets = {
        "wallets": len(key_wallets),
        "equal": equal_wallets,
        "differ": len(wallet_rows),
        "lost": lost,
        "doubled": doubled,
        "right_count_wrong_balance": wrong_balance,
        "rows": wallet_rows,
    }
    return {
        "lost": max(minutes["lost"], wallets["lost"]),
        "doubled": max(minutes["doubled"], wallets["doubled"]),
        "wrong_minute": wrong_minute,
        "equal": not minute_rows and not wallet_rows,
        "both_lost_and_doubled": lost > 0 and doubled > 0,
        "money_per_minute": minutes,
        "wallet_balance": wallets,
    }


def three_counts(result: dict) -> str:
    return (
        f"lost {result['lost']} · counted twice {result['doubled']} · "
        f"wrong minute {result['wrong_minute']}"
    )


def report(result: dict, rows: int = 6) -> str:
    """The result as the text the compare command prints."""
    minutes, wallets = result["money_per_minute"], result["wallet_balance"]
    lines = [
        "compare: the dashboard against the answer key",
        "",
        f"  lost            {result['lost']:>4}   transactions the dashboard never counted",
        f"  counted twice   {result['doubled']:>4}   transactions counted more than once",
        f"  wrong minute    {result['wrong_minute']:>4}   payments counted in a minute that is not their own",
        "",
        f"  money_per_minute   {minutes['equal']:>4} of {minutes['equal'] + minutes['differ']} rows equal the key"
        f"     lost {minutes['lost']}, twice {minutes['doubled']}, wrong minute {minutes['wrong_minute']}",
        f"  wallet_balance     {wallets['equal']:>4} of {wallets['equal'] + wallets['differ']} rows equal the key"
        f"     lost {wallets['lost']}, twice {wallets['doubled']}",
    ]
    odd = minutes["right_count_wrong_amount"] + wallets["right_count_wrong_balance"]
    if odd:
        lines.append(
            f"  right count, wrong money: {minutes['right_count_wrong_amount']} minutes, "
            f"{wallets['right_count_wrong_balance']} wallets"
        )
    if result["both_lost_and_doubled"]:
        lines.append(
            "  This run both lost and doubled transactions. "
            "'Wrong minute' may then be too high: trust the wallets."
        )
    if result["equal"]:
        lines += ["", "  The dashboard equals the answer key."]
        return "\n".join(lines)
    if rows and minutes["rows"]:
        lines += ["", "  money_per_minute, the first rows that differ:"]
        for row in minutes["rows"][:rows]:
            k, d = row["key"], row["dashboard"]
            lines.append(
                f"    {row['minute'][-5:]}  {row['merchant_category']:<11}"
                f" key {k['payments']:>2} paid {money(k['amount_cents']):>9}"
                f"    dashboard {d['payments']:>2} paid {money(d['amount_cents']):>9}"
            )
    if rows and wallets["rows"]:
        lines += ["", "  wallet_balance, the first rows that differ:"]
        for row in wallets["rows"][:rows]:
            k, d = row["key"], row["dashboard"]
            lines.append(
                f"    {row['wallet_id']}  key {k['transactions']:>2} counted, balance {money(k['balance_cents']):>9}"
                f"    dashboard {d['transactions']:>2} counted, balance {money(d['balance_cents']):>9}"
            )
    return "\n".join(lines)
