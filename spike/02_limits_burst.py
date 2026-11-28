"""Spike step 6: does the emulator enforce the real per-shard limits?

Real Kinesis (provisioned mode), per shard: writes 1 MB/s or 1,000 records/s,
reads 2 MB/s and 5 GetRecords calls/s. Over the limit you get
ProvisionedThroughputExceededException. We burst far above that, on ONE shard.

Run:  uv run --no-project --with boto3 python spike/02_limits_burst.py
"""
import datetime
import os
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:14566")
STREAM = "spike-burst"
kin = boto3.client("kinesis", endpoint_url=ENDPOINT, region_name="us-east-1",
                   aws_access_key_id="test", aws_secret_access_key="test",
                   config=Config(retries={"max_attempts": 1, "mode": "standard"}))  # no silent retries

try:
    kin.delete_stream(StreamName=STREAM)
    time.sleep(1)
except ClientError:
    pass
kin.create_stream(StreamName=STREAM, ShardCount=1)
while kin.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]["StreamStatus"] != "ACTIVE":
    time.sleep(0.3)


def burst(label, batches, per_batch, size):
    ok = failed = thrott = 0
    codes = {}
    t0 = time.time()
    for _ in range(batches):
        try:
            r = kin.put_records(StreamName=STREAM, Records=[
                {"Data": b"x" * size, "PartitionKey": "same-key"} for _ in range(per_batch)])
            failed += r["FailedRecordCount"]
            ok += per_batch - r["FailedRecordCount"]
            for rec in r["Records"]:
                if "ErrorCode" in rec:
                    codes[rec["ErrorCode"]] = codes.get(rec["ErrorCode"], 0) + 1
        except ClientError as e:
            thrott += 1
            c = e.response["Error"]["Code"]
            codes[c] = codes.get(c, 0) + 1
    dt = time.time() - t0
    print(f"{label}: accepted={ok} failed_records={failed} failed_calls={thrott} in {dt:.2f}s "
          f"=> {ok / dt:,.0f} rec/s, {ok * size / dt / 1e6:.1f} MB/s on one shard; error codes={codes}")


# 1) record-count limit: 20,000 small records, real limit is 1,000 records/s per shard
burst("count burst ", batches=40, per_batch=500, size=50)
# 2) byte limit: 60 MB, real limit is 1 MB/s per shard
burst("bytes burst ", batches=15, per_batch=40, size=100_000)

# 3) read limit: real limit is 5 GetRecords calls per second per shard
it = kin.get_shard_iterator(StreamName=STREAM, ShardId="shardId-000000000000",
                            ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
t0, calls, errs = time.time(), 0, {}
for _ in range(200):
    try:
        kin.get_records(ShardIterator=it, Limit=1)
        calls += 1
    except ClientError as e:
        c = e.response["Error"]["Code"]
        errs[c] = errs.get(c, 0) + 1
dt = time.time() - t0
print(f"read burst  : {calls} GetRecords calls ok in {dt:.2f}s => {calls / dt:,.0f} calls/s; errors={errs}")

# 4) hard API limits (these are request validation, not throttling)
for label, fn in [
    ("record > 1 MB (real: refused)", lambda: kin.put_record(StreamName=STREAM, PartitionKey="k", Data=b"x" * (1024 * 1024 + 1))),
    ("PutRecords with 501 records (real: refused)", lambda: kin.put_records(StreamName=STREAM, Records=[{"Data": b"x", "PartitionKey": "k"}] * 501)),
    ("partition key of 257 chars (real: refused)", lambda: kin.put_record(StreamName=STREAM, PartitionKey="k" * 257, Data=b"x")),
]:
    try:
        fn()
        print(f"validation  : {label} -> ACCEPTED")
    except ClientError as e:
        print(f"validation  : {label} -> refused: {e.response['Error']['Code']}")

# 5) AT_TIMESTAMP iterator, one hour back: real Kinesis returns every record
it = kin.get_shard_iterator(StreamName=STREAM, ShardId="shardId-000000000000", ShardIteratorType="AT_TIMESTAMP",
                            Timestamp=datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=1))["ShardIterator"]
r = kin.get_records(ShardIterator=it, Limit=10)
print(f"AT_TIMESTAMP (1h ago): {len(r['Records'])} records in first call, MillisBehindLatest={r.get('MillisBehindLatest')}")
it = kin.get_shard_iterator(StreamName=STREAM, ShardId="shardId-000000000000", ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
r = kin.get_records(ShardIterator=it, Limit=10)
print(f"TRIM_HORIZON: {len(r['Records'])} records, first ApproximateArrivalTimestamp={r['Records'][0]['ApproximateArrivalTimestamp']}, "
      f"MillisBehindLatest={r.get('MillisBehindLatest')}, now={datetime.datetime.now().astimezone()}")
d = kin.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]
print("retention hours:", d["RetentionPeriodHours"], "| mode:", d.get("StreamModeDetails"))
kin.delete_stream(StreamName=STREAM)
