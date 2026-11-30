"""The spend alerts the job raised, held against the answer key's."""

import json
from datetime import datetime, timezone
from pathlib import Path

from marigold_pipeline.config import PROJECT_DIR

KEY = PROJECT_DIR / "answer_key" / "answer_key.json"


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000")


def against_key(raised: list[dict], key_path: Path = KEY) -> dict:
    """Equal when the job raised exactly the key's alerts: the same wallet, moment, amount and payments."""
    key = json.loads(key_path.read_text())["spend_alerts"]
    made = [
        {
            "wallet_id": a["wallet_id"],
            "at": _iso(a["at_ms"]),
            "spent_cents": a["spent_cents"],
            "since": _iso(a["since_ms"]),
            "transactions": a["transactions"],
        }
        for a in raised
    ]
    wanted = [
        {k: a[k] for k in ("wallet_id", "at", "spent_cents", "since", "transactions")} for a in key
    ]
    equal = sorted(made, key=lambda a: a["at"]) == sorted(wanted, key=lambda a: a["at"])
    missing = [a for a in wanted if a not in made]
    extra = [a for a in made if a not in wanted]
    lines = [
        f"spend alerts: {len(made)} raised, {len(wanted)} in the answer key: "
        + ("equal." if equal else "they differ.")
    ]
    lines += [
        f"  raised    {a['wallet_id']} at {a['at'][11:19]}: {a['spent_cents'] / 100:,.2f} dollars since {a['since'][11:19]}"
        for a in made
    ]
    lines += [f"  missing   {a['wallet_id']} at {a['at'][11:19]}" for a in missing]
    lines += [f"  not real  {a['wallet_id']} at {a['at'][11:19]}" for a in extra]
    return {
        "equal": equal,
        "made": made,
        "missing": missing,
        "extra": extra,
        "text": "\n".join(lines),
    }
