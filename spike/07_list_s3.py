"""List what a job wrote under a prefix of the emulated S3 bucket.

Run:  uv run --no-project --with boto3 python spike/07_list_s3.py [prefix]
"""
import collections
import os
import sys

import boto3

prefix = sys.argv[1] if len(sys.argv) > 1 else "rate-job/"
s3 = boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:14566"),
                  region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
keys = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket="spike-checkpoints", Prefix=prefix):
    keys += [(o["Key"], o["Size"]) for o in page.get("Contents", [])]
top = collections.Counter(k[len(prefix):].split("/")[0] for k, _ in keys)
print(f"{len(keys)} objects under s3://spike-checkpoints/{prefix}  by folder: {dict(top)}")
for k, size in keys:
    if "/offsets/" in k or "/commits/" in k or k.endswith("metadata"):
        print(f"  {k}  ({size} bytes)")
