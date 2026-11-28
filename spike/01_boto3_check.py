"""Spike step 3: Kinesis, S3 and DynamoDB against the local emulator, with boto3.

Run:  uv run --no-project --with boto3 python spike/01_boto3_check.py
"""
import json
import os
import time
import traceback

import boto3

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:14566")
STREAM = os.environ.get("STREAM", "spike-transactions")
KW = dict(endpoint_url=ENDPOINT, region_name="us-east-1",
          aws_access_key_id="test", aws_secret_access_key="test")
kin = boto3.client("kinesis", **KW)
s3 = boto3.client("s3", **KW)
ddb = boto3.client("dynamodb", **KW)
results = []


def step(name):
    def deco(fn):
        try:
            out = fn()
            results.append((name, "OK", str(out)))
            print(f"[OK]   {name}: {out}")
        except Exception as e:  # report every failure, never hide it
            results.append((name, "FAIL", f"{type(e).__name__}: {e}"))
            print(f"[FAIL] {name}: {type(e).__name__}: {e}")
            traceback.print_exc()
        return fn
    return deco


def wait_active():
    for _ in range(60):
        d = kin.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]
        if d["StreamStatus"] == "ACTIVE":
            return d
        time.sleep(0.5)
    raise TimeoutError("stream not ACTIVE")


def read_shard(shard_id, itype="TRIM_HORIZON"):
    it = kin.get_shard_iterator(StreamName=STREAM, ShardId=shard_id,
                                ShardIteratorType=itype)["ShardIterator"]
    recs, empty = [], 0
    while it and empty < 3:
        r = kin.get_records(ShardIterator=it, Limit=100)
        recs += r["Records"]
        empty = empty + 1 if not r["Records"] else 0
        it = r.get("NextShardIterator")
    return recs


@step("kinesis: create stream with 2 shards")
def _():
    try:
        kin.delete_stream(StreamName=STREAM)
        time.sleep(1)
    except kin.exceptions.ResourceNotFoundException:
        pass
    kin.create_stream(StreamName=STREAM, ShardCount=2)
    d = wait_active()
    shards = kin.list_shards(StreamName=STREAM)["Shards"]
    assert len(shards) == 2, shards
    return {"status": d["StreamStatus"], "arn": d["StreamARN"],
            "shards": [(s["ShardId"], s["HashKeyRange"]) for s in shards]}


put = {}


@step("kinesis: put 20 records with partition keys")
def _():
    for i in range(20):
        key = f"card-{i % 5}"
        r = kin.put_record(StreamName=STREAM, PartitionKey=key,
                           Data=json.dumps({"n": i, "card": key, "amount": 10 + i}).encode())
        put.setdefault(r["ShardId"], []).append((i, r["SequenceNumber"]))
    return {k: len(v) for k, v in put.items()}


@step("kinesis: read back with a shard iterator, check order in each shard")
def _():
    out = {}
    total = 0
    for s in kin.list_shards(StreamName=STREAM)["Shards"]:
        recs = read_shard(s["ShardId"])
        ns = [json.loads(r["Data"])["n"] for r in recs]
        seqs = [int(r["SequenceNumber"]) for r in recs]
        assert ns == sorted(ns), f"n not in put order in {s['ShardId']}: {ns}"
        assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs), "sequence numbers not increasing"
        assert ns == [n for n, _ in put.get(s["ShardId"], [])], "read differs from what put_record reported"
        keys = {r["PartitionKey"] for r in recs}
        out[s["ShardId"]] = {"count": len(recs), "n": ns, "keys": sorted(keys)}
        total += len(recs)
    assert total == 20, total
    all_keys = [set(v["keys"]) for v in out.values()]
    assert not (all_keys[0] & all_keys[1]), "one key landed in two shards"
    return out


@step("kinesis: AT_SEQUENCE_NUMBER / LATEST / AT_TIMESTAMP iterators")
def _():
    sid, lst = next(iter(put.items()))
    it = kin.get_shard_iterator(StreamName=STREAM, ShardId=sid, ShardIteratorType="AFTER_SEQUENCE_NUMBER",
                                StartingSequenceNumber=lst[0][1])["ShardIterator"]
    after = len(kin.get_records(ShardIterator=it)["Records"])
    assert after == len(lst) - 1, (after, len(lst))
    it = kin.get_shard_iterator(StreamName=STREAM, ShardId=sid, ShardIteratorType="LATEST")["ShardIterator"]
    latest = len(kin.get_records(ShardIterator=it)["Records"])
    assert latest == 0
    import datetime
    it = kin.get_shard_iterator(StreamName=STREAM, ShardId=sid, ShardIteratorType="AT_TIMESTAMP",
                                Timestamp=datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=1))["ShardIterator"]
    at_ts = len(kin.get_records(ShardIterator=it)["Records"])
    assert at_ts == len(lst), (at_ts, len(lst))
    return {"after_first_seq": after, "latest": latest, "at_timestamp_1h_ago": at_ts}


@step("kinesis: split a shard")
def _():
    s = kin.list_shards(StreamName=STREAM)["Shards"][0]
    lo, hi = int(s["HashKeyRange"]["StartingHashKey"]), int(s["HashKeyRange"]["EndingHashKey"])
    kin.split_shard(StreamName=STREAM, ShardToSplit=s["ShardId"], NewStartingHashKey=str((lo + hi) // 2))
    wait_active()
    shards = kin.list_shards(StreamName=STREAM)["Shards"]
    kids = [x for x in shards if x.get("ParentShardId") == s["ShardId"]]
    assert len(kids) == 2, shards
    parent = [x for x in shards if x["ShardId"] == s["ShardId"]]
    closed = bool(parent) and "EndingSequenceNumber" in parent[0]["SequenceNumberRange"]
    open_n = kin.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]["OpenShardCount"]
    # the parent must still be readable, and its iterator must end (NextShardIterator = None)
    it = kin.get_shard_iterator(StreamName=STREAM, ShardId=s["ShardId"], ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
    n, ended = 0, False
    for _ in range(10):
        r = kin.get_records(ShardIterator=it)
        n += len(r["Records"])
        it = r.get("NextShardIterator")
        if not it:
            ended = True
            break
    return {"children": [k["ShardId"] for k in kids], "parent_closed": closed, "open_shards": open_n,
            "parent_records_still_readable": n, "parent_iterator_ends": ended,
            "ChildShards_in_GetRecords": [c["ShardId"] for c in r.get("ChildShards", [])]}


@step("kinesis: put after split goes to open shards only")
def _():
    open_ids = {x["ShardId"] for x in kin.list_shards(StreamName=STREAM)["Shards"]
                if "EndingSequenceNumber" not in x["SequenceNumberRange"]}
    used = set()
    for i in range(20, 40):
        used.add(kin.put_record(StreamName=STREAM, PartitionKey=f"card-{i % 5}",
                                Data=json.dumps({"n": i}).encode())["ShardId"])
    assert used <= open_ids, (used, open_ids)
    return {"open": sorted(open_ids), "used": sorted(used)}


@step("kinesis: merge two shards")
def _():
    shards = [x for x in kin.list_shards(StreamName=STREAM)["Shards"]
              if "EndingSequenceNumber" not in x["SequenceNumberRange"]]
    shards.sort(key=lambda x: int(x["HashKeyRange"]["StartingHashKey"]))
    a, b = shards[0], shards[1]
    kin.merge_shards(StreamName=STREAM, ShardToMerge=a["ShardId"], AdjacentShardToMerge=b["ShardId"])
    wait_active()
    after = kin.list_shards(StreamName=STREAM)["Shards"]
    child = [x for x in after if x.get("ParentShardId") == a["ShardId"]
             and x.get("AdjacentParentShardId") == b["ShardId"]]
    assert len(child) == 1, after
    open_n = kin.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]["OpenShardCount"]
    return {"merged": [a["ShardId"], b["ShardId"]], "child": child[0]["ShardId"], "open_shards": open_n,
            "all_shards": len(after)}


@step("kinesis: enhanced fan-out: register consumer")
def _():
    arn = kin.describe_stream_summary(StreamName=STREAM)["StreamDescriptionSummary"]["StreamARN"]
    c = kin.register_stream_consumer(StreamARN=arn, ConsumerName="spike-efo")["Consumer"]
    for _ in range(40):
        d = kin.describe_stream_consumer(ConsumerARN=c["ConsumerARN"])["ConsumerDescription"]
        if d["ConsumerStatus"] == "ACTIVE":
            break
        time.sleep(0.5)
    lst = [x["ConsumerName"] for x in kin.list_stream_consumers(StreamARN=arn)["Consumers"]]
    put["_consumer"] = c["ConsumerARN"]
    return {"arn": c["ConsumerARN"], "status": d["ConsumerStatus"], "listed": lst}


@step("kinesis: enhanced fan-out: SubscribeToShard returns records")
def _():
    open_shards = [x for x in kin.list_shards(StreamName=STREAM)["Shards"]
                   if "EndingSequenceNumber" not in x["SequenceNumberRange"]]
    got = {}
    for s in open_shards:
        resp = kin.subscribe_to_shard(ConsumerARN=put["_consumer"], ShardId=s["ShardId"],
                                      StartingPosition={"Type": "TRIM_HORIZON"})
        n, t0 = 0, time.time()
        for ev in resp["EventStream"]:
            n += len(ev.get("SubscribeToShardEvent", {}).get("Records", []))
            if time.time() - t0 > 4:
                break
        resp["EventStream"].close()
        got[s["ShardId"]] = n
    return got


@step("s3: create bucket, put and get an object, list")
def _():
    b = "spike-checkpoints"
    try:
        s3.create_bucket(Bucket=b)
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    s3.put_object(Bucket=b, Key="hello/one.txt", Body=b"hello spike")
    body = s3.get_object(Bucket=b, Key="hello/one.txt")["Body"].read()
    assert body == b"hello spike"
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=b, Prefix="hello/").get("Contents", [])]
    return {"body": body.decode(), "keys": keys}


@step("dynamodb: create table, put and get an item, conditional write")
def _():
    t = "spike-leases"
    try:
        ddb.delete_table(TableName=t)
    except ddb.exceptions.ResourceNotFoundException:
        pass
    ddb.create_table(TableName=t, BillingMode="PAY_PER_REQUEST",
                     AttributeDefinitions=[{"AttributeName": "leaseKey", "AttributeType": "S"}],
                     KeySchema=[{"AttributeName": "leaseKey", "KeyType": "HASH"}])
    ddb.get_waiter("table_exists").wait(TableName=t, WaiterConfig={"Delay": 1, "MaxAttempts": 20})
    ddb.put_item(TableName=t, Item={"leaseKey": {"S": "shardId-000000000000"},
                                    "checkpoint": {"S": "123"}, "leaseCounter": {"N": "1"}})
    item = ddb.get_item(TableName=t, Key={"leaseKey": {"S": "shardId-000000000000"}}, ConsistentRead=True)["Item"]
    # a lease table lives on conditional writes: a stale writer must be refused
    refused = False
    try:
        ddb.put_item(TableName=t, Item={"leaseKey": {"S": "shardId-000000000000"}, "leaseCounter": {"N": "9"}},
                     ConditionExpression="leaseCounter = :c", ExpressionAttributeValues={":c": {"N": "0"}})
    except ddb.exceptions.ConditionalCheckFailedException:
        refused = True
    assert refused, "conditional write was not refused"
    return {"item": item, "stale_conditional_write_refused": refused}


print("\n==== SUMMARY ====")
for n, s, _ in results:
    print(f"{s:5} {n}")
