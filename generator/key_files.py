"""Write the answer key as files: answer_key/answer_key.json and answer_key/planted_cases.json.

    uv run python -m generator key           write the two files
    uv run python -m generator key --check   fail if a file is out of date

The files are kept in the repository, so anybody can read the right numbers without running
anything. A test fails when a file no longer equals what the generator makes.
"""

import json
from collections import Counter
from pathlib import Path

from generator import cases, truth
from generator.catalog import (
    ALERT_LIMIT_CENTS,
    CATEGORIES,
    MERCHANTS,
    SEED,
    STREAM_END,
    STREAM_START,
    minute_text,
)
from generator.generate import transactions

FOLDER = Path(__file__).resolve().parent.parent / "answer_key"
ANSWER_KEY = FOLDER / "answer_key.json"
PLANTED_CASES = FOLDER / "planted_cases.json"


def answer_key() -> dict:
    all_of_them = transactions()
    kinds = Counter(t.kind for t in all_of_them)
    minutes = truth.money_per_minute(all_of_them)
    wallets = truth.wallet_balance(all_of_them)
    return {
        "about": "The true numbers of the fixed stream. Money is in whole cents. A transaction belongs to the minute it really happened in.",
        "stream": {
            "seed": SEED,
            "first_minute": minute_text(STREAM_START),
            "last_minute": minute_text(STREAM_END).replace("13:00", "12:59"),
            "transactions": len(all_of_them),
            "top_ups": kinds["top_up"],
            "payments": kinds["payment"],
            "refunds": kinds["refund"],
            "wallets": len(wallets),
            "merchants": len(MERCHANTS),
            "merchant_categories": list(CATEGORIES),
            "payments_cents": sum(c["amount_cents"] for c in minutes.values()),
            "alert_limit_cents": ALERT_LIMIT_CENTS,
        },
        "money_per_minute": [
            {"minute": minute, "merchant_category": category, **cell}
            for (minute, category), cell in minutes.items()
        ],
        "wallet_balance": [{"wallet_id": wallet, **row} for wallet, row in wallets.items()],
        "spend_alerts": truth.spend_alerts(all_of_them),
    }


def _text(value: dict) -> str:
    return json.dumps(value, indent=1) + "\n"


def write() -> None:
    FOLDER.mkdir(exist_ok=True)
    ANSWER_KEY.write_text(_text(answer_key()))
    PLANTED_CASES.write_text(_text(cases.build()))


def up_to_date() -> bool:
    return (
        ANSWER_KEY.exists()
        and PLANTED_CASES.exists()
        and ANSWER_KEY.read_text() == _text(answer_key())
        and PLANTED_CASES.read_text() == _text(cases.build())
    )
