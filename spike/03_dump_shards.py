"""Print every shard (open and closed) and the records each one returns from TRIM_HORIZON.

Run:  uv run --no-project --with boto3 python spike/03_dump_shards.py [stream]
"""
import json
import os
import sys

import boto3

STREAM = sys.argv[1] if len(sys.argv) > 1 else "spike-transactions"
kin = boto3.client("kinesis", endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:14566"),
                   region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
total = 0
for s in kin.list_shards(StreamName=STREAM)["Shards"]:
    it = kin.get_shard_iterator(StreamName=STREAM, ShardId=s["ShardId"], ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
    ns, empty = [], 0
    while it and empty < 3:
        r = kin.get_records(ShardIterator=it)
        ns += [json.loads(x["Data"]).get("n") for x in r["Records"]]
        empty = empty + 1 if not r["Records"] else 0
        it = r.get("NextShardIterator")
    total += len(ns)
    rng = s["SequenceNumberRange"]
    print(s["ShardId"], "parents:", s.get("ParentShardId"), s.get("AdjacentParentShardId"),
          "| CLOSED" if "EndingSequenceNumber" in rng else "| open",
          "| iterator ended" if it is None else "| iterator still live",
          f"| {len(ns)} records n={ns}")
print("total records over all shards:", total)
