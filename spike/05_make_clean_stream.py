"""Create a stream with 2 open shards and 20 records, with NO split and NO merge.

Run:  uv run --no-project --with boto3 python spike/05_make_clean_stream.py [stream] [endpoint]
"""
import json
import os
import sys
import time

import boto3

STREAM = sys.argv[1] if len(sys.argv) > 1 else "spike-clean"
ep = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("AWS_ENDPOINT_URL", "http://localhost:14566")
kin = boto3.client("kinesis", endpoint_url=ep, region_name="us-east-1",
                   aws_access_key_id="test", aws_secret_access_key="test")
try:
    kin.delete_stream(StreamName=STREAM)
    time.sleep(1)
except kin.exceptions.ResourceNotFoundException:
    pass
kin.create_stream(StreamName=STREAM, ShardCount=2)
while kin.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]["StreamStatus"] != "ACTIVE":
    time.sleep(0.3)
start = int(sys.argv[3]) if len(sys.argv) > 3 else 0
for i in range(start, start + 20):
    kin.put_record(StreamName=STREAM, PartitionKey=f"card-{i % 5}",
                   Data=json.dumps({"n": i, "card": f"card-{i % 5}", "amount": 10 + i}).encode())
print("created", STREAM, "on", ep, "with 20 records, n =", start, "to", start + 19)
