"""Put 20 more records on an existing stream (to prove a running job sees new data).

Run:  uv run --no-project --with boto3 python spike/06_put_more.py [stream] [first_n] [endpoint]
"""
import json
import os
import sys

import boto3

STREAM = sys.argv[1] if len(sys.argv) > 1 else "spike-clean"
start = int(sys.argv[2]) if len(sys.argv) > 2 else 100
ep = sys.argv[3] if len(sys.argv) > 3 else os.environ.get("AWS_ENDPOINT_URL", "http://localhost:14566")
kin = boto3.client("kinesis", endpoint_url=ep, region_name="us-east-1",
                   aws_access_key_id="test", aws_secret_access_key="test")
for i in range(start, start + 20):
    kin.put_record(StreamName=STREAM, PartitionKey=f"card-{i % 5}",
                   Data=json.dumps({"n": i, "card": f"card-{i % 5}", "amount": 10 + i}).encode())
print("put 20 records on", STREAM, "n =", start, "to", start + 19)
