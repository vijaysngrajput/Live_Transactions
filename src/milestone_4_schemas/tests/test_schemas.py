"""Which change of shape the registry accepts, and what the data contract says."""

import json

import pytest

from marigold_pipeline import registry, schemas
from tests.conftest import message


def test_a_new_field_with_a_default_is_accepted_and_a_rename_is_refused(where):
    registry.register(where, 1)
    assert registry.compatible(where, 2) and not registry.compatible(where, 3)
    registry.register(where, 2)
    with pytest.raises(registry.ReleaseRefused):
        registry.register(where, 3)
    assert registry.versions(where) == [1, 2]


def test_a_new_field_with_no_default_is_refused(where):
    registry.register(where, 1)
    no_default = {**schemas.V1, "fields": schemas.V1["fields"] + [{"name": "channel", "type": "string"}]}
    from confluent_kafka.schema_registry import Schema

    assert not registry.client().test_compatibility(where.subject, Schema(json.dumps(no_default), "AVRO"))


@pytest.mark.needs_nothing
@pytest.mark.parametrize(
    ("change", "rule"),
    [
        ({"amount": "1840"}, "amount must be dollars with two places"),
        ({"amount": "0.00"}, "amount must be dollars with two places"),
        ({"kind": "gift"}, "kind is top_up, payment or refund"),
        ({"merchant_category": ""}, "a payment names its merchant category"),
        ({"wallet_id": ""}, "never empty"),
    ],
)
def test_the_contract_names_the_rule_a_message_breaks(change, rule):
    assert rule in schemas.broken_rule({**message(), **change})


@pytest.mark.needs_nothing
def test_a_good_message_keeps_the_contract():
    assert schemas.broken_rule(message()) == ""
