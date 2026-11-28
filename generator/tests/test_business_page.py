"""The business page must never show a number that the generator did not produce."""

import re

from generator import business_page, truth
from generator.generate import transactions


def test_the_page_holds_exactly_what_the_code_produces_now():
    assert business_page.page_data() == business_page.build(), (
        "marigold_pay.html is out of date. Run: uv run python -m generator.business_page"
    )


def test_the_page_is_one_self_contained_file():
    html = business_page.PAGE.read_text(encoding="utf-8")
    assert not re.search(r'(src|href)="https?://', html)
    assert "<script src" not in html and "<link " not in html
    assert html.count('<script type="application/json" id="page-data">') == 1


def test_the_five_boxes_are_in_the_fixed_order():
    data = business_page.page_data()
    assert [s["name"] for s in data["stages"]] == [
        "Phones", "Transport", "Processor", "Store", "Dashboard",
    ]  # fmt: skip
    assert [s["role"] for s in data["stages"]] == [
        "generator", "carries", "adds up", "serves", "shows",
    ]  # fmt: skip
    walked = [step["stage"] for step in data["steps"]]
    order = [s["id"] for s in data["stages"]]
    assert sorted(set(walked), key=order.index) == order  # every box is visited
    assert walked == sorted(walked, key=order.index)  # and never backwards


def test_the_followed_payment_is_the_first_coffee():
    data = business_page.page_data()
    assert data["followed"] == {
        "transaction_id": "W044-0002",
        "wallet_id": "W044",
        "amount": "$3.75",
        "shop": "Kettle & Cup",
        "at": "12:08:12",
    }
    message = dict(data["steps"][1]["show"]["rows"])
    assert message["transaction_id"] == "W044-0002" and message["amount"] == "3.75"
    assert [f["field"] for f in data["fields"]] == list(transactions()[0].message())


def test_the_end_of_the_road_is_the_answer_key():
    data = business_page.page_data()
    key = truth.money_per_minute(transactions())[("2026-11-27T12:08", "cafe")]
    end = dict(data["steps"][6]["show"]["rows"])
    assert end["12:08 cafe, payments"] == str(key["payments"])
    assert end["12:08 cafe, money"] == f"${key['amount_cents'] // 100}.{key['amount_cents'] % 100:02d}"
    wallet = truth.wallet_balance(transactions())["W044"]
    assert end["wallet W044, transactions"] == str(wallet["transactions"])


def test_the_three_groups_are_there_each_with_a_real_wrong_number():
    groups = business_page.page_data()["groups"]
    assert [g["id"] for g in groups] == ["payments_lead", "customers", "risk_team"]
    assert [g["reads"] for g in groups] == ["money_per_minute", "wallet_balance", "spend_alerts"]
    for group in groups:
        assert group["rows"] and all(row["right"] != row["wrong"] for row in group["rows"])
    lead, customers, risk = groups
    assert "4 transactions" in lead["example"]
    assert (lead["rows"][0]["right"], lead["rows"][0]["wrong"]) == ("3", "1")
    assert (customers["rows"][0]["right"], customers["rows"][0]["wrong"]) == ("$14.82", "-$4.96")
    assert "$154.50" in risk["example"] and "$149.50" in risk["example"]


def test_the_outputs_the_question_and_the_things_that_are_not_wrong():
    data = business_page.page_data()
    assert [o["table"] for o in data["outputs"]] == [
        "money_per_minute", "wallet_balance", "spend_alerts",
    ]  # fmt: skip
    assert data["question"] == (
        "How much money moved in the last minute, how old is that number, and can I trust it?"
    )
    assert [p["factor"] for p in data["question_parts"]] == ["Correct", "Fresh", "Survives"]
    assert [n["id"] for n in data["not_wrong"]] == ["A", "B", "C", "D"]
