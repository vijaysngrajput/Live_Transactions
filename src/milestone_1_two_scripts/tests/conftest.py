"""Every test gets its own empty folder. No test touches data/m1, your own run."""

import json
from pathlib import Path

import pytest

from marigold_pipeline.config import Paths

PROJECT_DIR = Path(__file__).resolve().parents[3]


@pytest.fixture
def where(tmp_path) -> Paths:
    paths = Paths(tmp_path / "m1")
    paths.reset()
    return paths


@pytest.fixture(scope="session")
def planted_cases() -> dict:
    cases = json.loads((PROJECT_DIR / "answer_key" / "planted_cases.json").read_text())
    return {case["case"]: case for case in cases["cases"]}


def message(transaction_id="W001-0001", kind="payment", amount="18.40", category="cafe", sent="2026-11-27T12:07:31.250"):
    return {
        "transaction_id": transaction_id,
        "wallet_id": transaction_id[:4],
        "kind": kind,
        "amount": amount,
        "merchant_id": "M06" if kind != "top_up" else "",
        "merchant_category": category if kind != "top_up" else "",
        "event_time": sent,
        "sent_time": sent,
    }
