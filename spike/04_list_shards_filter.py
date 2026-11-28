"""Does the emulator honour the ListShards filters? Stream readers (Flink, KCL) depend on them.

Real Kinesis: AFTER_SHARD_ID returns only shards AFTER the given id. AT_LATEST returns only open shards.

Run:  uv run --no-project --with boto3 python spike/04_list_shards_filter.py [endpoint]
"""
import os
import sys

import boto3

ep = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("AWS_ENDPOINT_URL", "http://localhost:14566")
STREAM = "spike-transactions"
kin = boto3.client("kinesis", endpoint_url=ep, region_name="us-east-1",
                   aws_access_key_id="test", aws_secret_access_key="test")
ids = lambda r: [s["ShardId"][-1] for s in r["Shards"]]
allids = ids(kin.list_shards(StreamName=STREAM))
last = f"shardId-{int(allids[-1]):012d}"
print("endpoint:", ep)
print("no filter                        ->", allids)
for label, kw, want in [
    (f"ShardFilter AFTER_SHARD_ID {last[-1]}", dict(ShardFilter={"Type": "AFTER_SHARD_ID", "ShardId": last}), "[] (nothing after the last shard)"),
    ("ShardFilter AFTER_SHARD_ID 1", dict(ShardFilter={"Type": "AFTER_SHARD_ID", "ShardId": "shardId-000000000001"}), "only ids above 1"),
    ("ExclusiveStartShardId 1", dict(ExclusiveStartShardId="shardId-000000000001"), "only ids above 1"),
    ("ShardFilter AT_LATEST", dict(ShardFilter={"Type": "AT_LATEST"}), "only open shards"),
    ("ShardFilter AT_TRIM_HORIZON", dict(ShardFilter={"Type": "AT_TRIM_HORIZON"}), "shards open at the start of retention"),
]:
    try:
        print(f"{label:32} -> {ids(kin.list_shards(StreamName=STREAM, **kw))}   (real Kinesis: {want})")
    except Exception as e:
        print(f"{label:32} -> ERROR {type(e).__name__}: {e}")
