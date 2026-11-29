"""The object store: an emulated S3, where Spark keeps each query's checkpoint.

A checkpoint is the job's memory: which offsets of Kafka it has read, and its state (the sums
so far, and the ids it has seen). It lives in object storage, not on the machine that runs the
job, so a new machine can carry on where the old one stopped.
"""

import boto3

from marigold_pipeline.config import BUCKET, OBJECT_STORE, Space


def client():
    return boto3.client(
        "s3",
        endpoint_url=OBJECT_STORE,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def is_up() -> bool:
    try:
        client().list_buckets()
        return True
    except Exception:
        return False


def ensure_bucket() -> None:
    s3 = client()
    if BUCKET not in [b["Name"] for b in s3.list_buckets().get("Buckets", [])]:
        s3.create_bucket(Bucket=BUCKET)


def objects(prefix: str) -> list[str]:
    s3, keys, token = client(), [], None
    while True:
        page = s3.list_objects_v2(
            Bucket=BUCKET, Prefix=prefix, **({"ContinuationToken": token} if token else {})
        )
        keys += [o["Key"] for o in page.get("Contents", [])]
        if not page.get("IsTruncated"):
            return keys
        token = page["NextContinuationToken"]


def forget(space: Space) -> None:
    """Delete every checkpoint of a space: the next run starts from nothing."""
    ensure_bucket()
    s3 = client()
    for key in objects(space.name + "/"):
        s3.delete_object(Bucket=BUCKET, Key=key)
