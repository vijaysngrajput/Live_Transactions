"""Small helpers that talk to the schema registry: register a version, test a change, forget a subject."""

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError

from marigold_pipeline import schemas
from marigold_pipeline.config import REGISTRY, Space


class ReleaseRefused(Exception):
    """The registry refused a new version: it could not read the messages written before it."""


def client() -> SchemaRegistryClient:
    return SchemaRegistryClient({"url": REGISTRY})


def is_up() -> bool:
    try:
        client().get_subjects()
        return True
    except Exception:
        return False


def compatible(space: Space, version: int) -> bool:
    """Would the registry accept this version? It answers without keeping anything."""
    found = client()
    if space.subject not in found.get_subjects():
        return True
    return found.test_compatibility(space.subject, Schema(schemas.text(version), "AVRO"))


def register(space: Space, version: int) -> int:
    """Register a version under the space's subject. Returns its id. Raises ReleaseRefused if it is not compatible."""
    found = client()
    try:
        return found.register_schema(space.subject, Schema(schemas.text(version), "AVRO"))
    except SchemaRegistryError as error:
        if error.http_status_code == 409:
            raise ReleaseRefused(
                f"the registry refused version {version}: it could not read older messages"
            ) from error
        raise


def versions(space: Space) -> list[int]:
    found = client()
    return found.get_versions(space.subject) if space.subject in found.get_subjects() else []


def forget(space: Space) -> None:
    """Delete the subject and every version of it, for good."""
    found = client()
    if space.subject in found.get_subjects():
        found.delete_subject(space.subject, permanent=False)
        found.delete_subject(space.subject, permanent=True)
