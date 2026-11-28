# Spike: the local AWS emulator

## 1. What was tested

This spike tested three things. First: can a free local emulator give us Kinesis, S3 and DynamoDB with no account and no token. Second: can Apache Flink and Spark Structured Streaming read the emulated Kinesis stream. Third: can Spark write its checkpoint to the emulated S3. The test ran on **2026-11-28**. The machine: an Apple Silicon Mac (`uname -m` prints `arm64`), macOS 26.5.1 (build 25F80), Docker 28.3.0 with 7.65 GiB of memory given to Docker. Every result below was run on this machine on that day. Nothing is copied from a project page without a test, unless the line says "not tested".

**Short answer.** Floci works, and both engines can read it over plain `http`. But there are three real problems. They are in the table below and in section 4.

## 2. Results

| # | What was tested | Result | Evidence |
|---|---|---|---|
| 1 | Emulator starts (Floci 2.5.0), no account, no token | **Worked** | `floci 2.5.0 native ... started in 0.043s`. Health page lists `kinesis`, `s3`, `dynamodb` as `running`. Uses 83 MiB of memory |
| 2 | Kinesis: create a stream with 2 shards, put 20 records, read them back | **Worked** | 12 records in shard 1, 8 in shard 0. All 20 read back with a shard iterator |
| 3 | Order inside a shard | **Worked** | In each shard the records come back in the order they were put. Sequence numbers go up. One key is always in one shard |
| 4 | Shard split and merge (the API calls) | **Worked** | Split: parent closed, 2 children, parent still readable and its iterator ends. Merge: 1 child with 2 parents. New records go only to open shards |
| 4b | `ListShards` filters after a split | **Did not work** | `ShardFilter AFTER_SHARD_ID` and `ExclusiveStartShardId` are ignored. Floci returns all 5 shards every time. This breaks Flink (row 8b) |
| 5 | Enhanced fan-out: register a consumer, and `SubscribeToShard` | **Worked** (with boto3) | Consumer becomes `ACTIVE`. `SubscribeToShard` pushed 24 records from shard 1. Not tested from Flink or Spark |
| 6 | S3: create bucket, put and get an object | **Worked** | Body read back is `hello spike` |
| 7 | DynamoDB: create table, put and get an item | **Worked** | Item read back. A stale conditional write is refused with `ConditionalCheckFailedException` (a lease table needs this) |
| 8 | Flink reads Kinesis (Flink 2.3.0, Flink SQL), stream with no split | **Worked** | 20 rows printed, 0 duplicates, order kept in each shard. 20 new records put while the job ran: 40 rows, 0 duplicates. `aws.endpoint` with plain `http` is accepted |
| 8b | Flink reads a stream that was split and merged | **Did not work** | Same records printed again every 10 seconds. 56 rows after 20 s, but the stream holds 40. Cause: row 4b |
| 8c | Flink SQL metadata columns (`shard-id`, `sequence-number`, `timestamp`) | **Did not work** | `Row arity: 3, but serializer arity: 6`. A bug in the connector, not in the emulator |
| 8d | Flink checkpoint on the emulated S3 | **Worked** (not asked for, one quick test) | `Completed checkpoint 8`. Object `flink-job/<job id>/chk-8/_metadata` is in the bucket. Restore from it: not tested |
| 9 | Spark reads Kinesis, **Spark 3.5.9** + connector 1.4.2 (prebuilt jar) | **Worked** | 40 rows, 40 distinct. Also correct on the split-and-merged stream: 40 rows, 40 distinct |
| 9b | Spark reads Kinesis, **Spark 4.3.0** + connector built from source | **Worked**, on a stream with no split | 60 rows, 60 distinct. There is no prebuilt jar for Spark 4. It must be built |
| 9c | Spark 4.3.0 + that connector, on the split-and-merged stream | **Did not work** | Only 24 of 40 records, then `java.lang.StackOverflowError`. Same on MiniStack |
| 10 | Spark checkpoint on emulated S3, through `s3a://`, path-style | **Worked** | Spark 4.3.0: batches 0 to 7, then a restart continues at batch 8. 43 objects in the bucket (offsets, commits, state). Also worked with the Kinesis job, on Spark 3.5.9 and on Spark 4.3.0: after a restart only the 20 new records come |
| 11 | Shard limits enforced (1 MB/s or 1,000 records/s per shard) | **Not enforced** (proved) | One shard took 68,915 records/s and 52.7 MB/s. 0 failed records, 0 throttled calls. 886 `GetRecords` calls/s, no error |
| 11b | Hard size limits on one request | **Enforced** | A record over 1 MB, 501 records in one `PutRecords`, a 257-character key: all refused with `InvalidArgumentException` |
| 12 | MiniStack 1.5.45, same boto3 script (to compare) | **Worked** | 11 of 11 checks OK. It has the same `ShardFilter` problem, and it does not throttle either |
| 13 | kinesis-mock | **Not tested** | Not needed: the first choice works. Only its page was read |

## 3. Versions used

### The three emulators (from their own pages, read on 2026-11-28)

| | Floci | MiniStack | kinesis-mock |
|---|---|---|---|
| Exists | Yes. `floci-io/floci`, about 32,000 stars, last push on the test day | Yes. `ministackorg/ministack`, about 5,200 stars | Yes. `etspaceman/kinesis-mock`, 65 stars, last push 2026-10-02 |
| Licence | MIT | MIT | MIT |
| Account or token | None. Tested: it starts with nothing | None. Tested: it starts with nothing | None claimed. Not tested |
| Image | `floci/floci:2.5.0` (released 2026-11-15) | `ministackorg/ministack:1.5.45` (released 2026-11-26) | `ghcr.io/etspaceman/kinesis-mock`. Latest release is v0.6.2, but its README still shows `0.4.8` |
| Port | 4566, one address for all services | 4566, one address for all services | 4567 (https) and 4568 (http) |
| Claims | Kinesis "streams, shards, enhanced fan-out, split and merge", S3, DynamoDB, and many more | Kinesis (with split, merge, fan-out), S3, DynamoDB, "60+ services" | Kinesis only |

The list at `upgundecha/awesome-cloud-emulators` names Floci and MiniStack under "open source". It names LocalStack under "paid/commercial" and says its "activation requires authentication". kinesis-mock is not on the list.

### Images pulled (all kept)

| Image | Size shown by `docker images` | Needed later? |
|---|---|---|
| `floci/floci:2.5.0` | 391 MB | Yes |
| `flink:2.3.0-scala_2.12-java17` | 1.7 GB | Yes |
| `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` | 2.12 GB | Yes |
| `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu` | 1.83 GB | Only if the project chooses option B in section 6 |
| `ministackorg/ministack:1.5.45` | 262 MB | No. Used only to compare |
| `maven:3.9-eclipse-temurin-17` | 804 MB | Only to build the Spark 4 connector jar |

### Engines and connector artifacts

| Part | Version |
|---|---|
| Apache Flink | 2.3.0 (current stable on the Flink download page). Java 17 |
| Flink Kinesis connector | `org.apache.flink:flink-sql-connector-aws-kinesis-streams:6.0.1-2.0` (12 MB). The Flink page says it is compatible with Flink **2.0.x**. No newer one exists |
| Spark (current) | 4.3.0, Scala 2.13, Java 17, Hadoop 3.5.0 inside the image |
| Spark (older line) | 3.5.9 image, Scala 2.12, Hadoop 3.3.4. Maven has 3.5.10, Docker Hub has no 3.5.10 image |
| Spark Kinesis connector, Spark 3.5 | `spark-streaming-sql-kinesis-connector_2.12-1.4.2.jar` (85 MB). Prebuilt, from the public bucket `awslabs-code-us-east-1`. Not on Maven Central |
| Spark Kinesis connector, Spark 4 | `spark-streaming-sql-kinesis-connector_2.13-2.1.0-SNAPSHOT.jar` (87 MB). **Built from source**, `awslabs/spark-sql-kinesis-connector`, `main` branch, commit `3383b8d438af271cb8211e55a689930dbf18ea12`. Its `pom.xml` says group `com.amazon.emr` and Spark 4.1.0 |
| S3A for Spark 4.3.0 | `org.apache.hadoop:hadoop-aws:3.5.0`, `software.amazon.awssdk:bundle:2.35.4` (686 MB), `software.amazon.s3.analyticsaccelerator:analyticsaccelerator-s3:1.3.1` |
| S3A for Spark 3.5.9 | `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262` (281 MB) |
| S3 for Flink 2.3.0 | `flink-s3-fs-hadoop-2.3.0.jar`. It is already inside the Flink image, in `/opt/flink/opt/`. Copy it to `plugins/` |
| Python | boto3, newest version from `uv run --with boto3` |

The jars are in `spike/jars/` (1.1 GB). `spike/.gitignore` keeps them out of git. `spike/download_jars.sh` gets them again.

## 4. What did not work

### 4.1 Floci ignores the `ListShards` filters (row 4b)

Test: `spike/04_list_shards_filter.py`, on a stream with 5 shards (ids 0 to 4; shards 0, 2, 3 are closed).

```
no filter                        -> ['0', '1', '2', '3', '4']
ShardFilter AFTER_SHARD_ID 4     -> ['0', '1', '2', '3', '4']   (real Kinesis: nothing after the last shard)
ShardFilter AFTER_SHARD_ID 1     -> ['0', '1', '2', '3', '4']   (real Kinesis: only ids above 1)
ExclusiveStartShardId 1          -> ['0', '1', '2', '3', '4']   (real Kinesis: only ids above 1)
ShardFilter AT_LATEST            -> ['1', '4']                  (correct)
```

There is no error message. The call succeeds and gives the wrong list.

MiniStack 1.5.45 on the same test: `ExclusiveStartShardId` is correct, but `ShardFilter AFTER_SHARD_ID` and `AT_LATEST` are ignored.

### 4.2 Flink prints the same records again and again after a split or merge (row 8b)

- What was run: `spike/flink/read_kinesis.sql` on the stream `spike-transactions` (split once, merged once, 40 records).
- What happened: no error. The job stays `RUNNING`. After 20 seconds it had printed 56 rows. The count keeps growing.
- The JobManager log shows the closed shards given out again every 10 seconds:

```
17:22:21  Assigning shard shardId-000000000000 ...
17:22:31  Assigning shard shardId-000000000000 ...
17:22:41  Assigning shard shardId-000000000000 ...
```

- Cause: the Flink connector looks for new shards every 10 seconds with `ListShards` and the filter "after the last shard id I saw" (`ListShardsStartingPosition.fromShardId(lastSeenShardId)` in `KinesisStreamsSourceEnumerator`). Floci ignores the filter (4.1). So Flink sees the finished shards as new shards and reads them again.
- Tried on MiniStack too: same result. 88 rows after 40 seconds, 40 distinct.
- On a stream that was never split or merged, Flink is correct (row 8).
- Not tried: a Floci nightly image, and Flink's enhanced fan-out reader.

### 4.3 Flink SQL metadata columns fail (row 8c)

- What was run: `spike/flink/read_kinesis_with_metadata.sql`. The table has 3 data columns and 3 metadata columns (`shard-id`, `sequence-number`, `timestamp`). The connector's own code declares these columns as readable.
- Error:

```
java.io.IOException: Failed to deserialize JSON '{"n": 0, "card": "card-0", "amount": 10}'.
Caused by: org.apache.flink.streaming.runtime.tasks.ExceptionInChainedOperatorException: Could not forward element to next operator
Caused by: java.lang.IllegalArgumentException: Row arity: 3, but serializer arity: 6
```

- Cause: in connector 6.0.1 the table source keeps the list of asked metadata columns but never uses it when it builds the reader (`KinesisDynamicSource.getScanRuntimeProvider`). The `main` branch has the same code. So this is not about Flink 2.3 and not about the emulator.
- What works: the same table with no metadata columns (`spike/flink/read_kinesis.sql`).
- Effect: Flink SQL cannot show the shard id or the sequence number of a record. The DataStream API was not tested.

### 4.4 Spark: no connector jar for Spark 4, and the old jar does not load (row 9b)

Attempts, in order:

| # | Attempt | Result |
|---|---|---|
| 1 | Spark 4.3.0 + prebuilt connector 1.4.2 (Scala 2.12) | Failed: `java.lang.NoSuchMethodError: 'org.apache.spark.sql.types.StructType org.apache.spark.sql.types.StructType$.apply(scala.collection.Seq)'`. A Scala 2.12 jar cannot run on Spark 4 (Scala 2.13) |
| 2 | Look for a prebuilt 2.x jar | None. Maven Central: 404 for every group tried. Public bucket: `403 Forbidden` for `..._2.13-2.0.0.jar`. The GitHub release v2.0.0 has no files |
| 3 | Spark 3.5.9 + prebuilt 1.4.2, options from the README | Failed: `java.lang.IllegalArgumentException: Invalid endpoint url received. Cannot parse region: http://floci:4566` |
| 4 | Same, plus `.option("kinesis.kinesisRegion", "us-east-1")` | **Worked** |
| 5 | Spark 4.3.0 + connector built from `main` with Maven in Docker | **Worked** on a stream with no split |

Not tried: the tag `v2.0.0` built from source (it is built for Spark 4.0.1; a later change in the repository is named "imports for Spark 4.1 compatibility", so it may not run on 4.3).

### 4.5 Spark 4 connector loses records on a split-and-merged stream (row 9c)

- What was run: `submit_read_kinesis_spark4.sh spike-transactions`. The stream holds 40 records in 5 shards.
- What happened: batch 0 had 24 rows (only the shard that was never split). Batches 1 and 2 had 0 rows. Then:

```
Exception in thread "stream execution thread for [id = ..., runId = ...]" java.lang.StackOverflowError
	at java.base/java.util.regex.Pattern$Loop.match(Pattern.java:4921)
	at java.base/java.util.regex.Pattern$GroupTail.match(Pattern.java:4847)
	...
```

- The 16 records in the closed shards never came.
- Same result against MiniStack. Connector 1.4.2 on Spark 3.5.9 reads all 40 on both emulators. So the cause is most likely in the unreleased connector build (or in how it fits Spark 4.3), not in Floci. This was not proved against real AWS.

### 4.6 One missing jar for S3A on Spark 4.3.0 (fixed)

With only `hadoop-aws-3.5.0.jar` and the AWS bundle:

```
[CANNOT_LOAD_CHECKPOINT_FILE_MANAGER.UNCATEGORIZED] Error loading streaming checkpoint file manager for path=s3a://spike-checkpoints/rate-job.
Caused by: java.lang.NoClassDefFoundError: software/amazon/s3/analyticsaccelerator/request/ObjectClient
```

Fix: add `analyticsaccelerator-s3-1.3.1.jar`. Then it works.

### 4.7 Small things that are different from real Kinesis

- Sequence numbers are short, for example `1795886350261`. Real ones have 56 digits.
- Any access key and secret are accepted.
- Floci prints warnings at start about the Docker socket (`Could not reconcile orphaned EC2 containers`). They do no harm here.

## 5. Where the brief and reality disagree

| The brief says | What is true |
|---|---|
| Floci gives "split and merge" | The calls work. But `ListShards` filters do not, so Flink reads closed shards again and again |
| Flink connector is pointed at a local address with `aws.endpoint` | True. Plain `http` is accepted. You must also give `stream.arn` (the full ARN, not the stream name), `aws.region`, and `aws.credentials.provider = BASIC` with a key and secret |
| "The Flink Kinesis connector" for the current Flink | The newest connector (6.0.1-2.0) is declared for Flink 2.0.x. Current Flink is 2.3.0. It worked on 2.3.0 in this test, but nobody upstream promises that |
| Spark connector is pointed at a local address with `kinesis.endpointUrl` | True, but not enough. You also need `kinesis.kinesisRegion`. If not: `Cannot parse region` |
| The Spark connector's page "is tested with Spark 3.2 and above and does not name Spark 4" | The README still says that sentence. But the code moved: release v2.0.0 (2026-04-10) is for Spark 4.0.1 and Scala 2.13 only, and `main` is for Spark 4.1.0. The 1.4.x line is for Spark 3 |
| (not said) | The Spark connector is not on Maven Central. The only prebuilt jar is 1.4.2. For Spark 4 you build it yourself. The README says group `org.apache.spark`, the `pom.xml` says `com.amazon.emr` |
| Known risk: "a connector that refuses a plain `http` address" | It did not happen. Flink, Spark and S3A all accept `http://floci:4566` |
| MiniStack is "a drop-in for the same address" | True. Same port, and the same boto3 script passes with no change |
| kinesis-mock is "one small container" | Not tested. Its README shows tag `0.4.8`, the latest release is v0.6.2. It has two ports: 4567 (https) and 4568 (http) |
| "Assume it does not [enforce limits], unless you prove it does" | Proved: it does not. Only the size limits of one request are enforced |
| LocalStack "needs an account and a token to start" | The list agrees: "activation requires authentication". Not tested (LocalStack was not run) |
| Spark version to choose, "4.x or 3.5" | Current is 4.3.0. The 3.5 line is at 3.5.10 on Maven, 3.5.9 on Docker Hub |

## 6. Recommendation

**Emulator: use Floci, pinned to `floci/floci:2.5.0`.** It starts in under a second, uses about 83 MiB, needs nothing, and gives Kinesis, S3 and DynamoDB at one address. MiniStack is a real second choice: it passed the same script. There is no reason to switch, because MiniStack has the same `ShardFilter` gap. kinesis-mock is not needed.

**Versions to pin**

| Part | Pin |
|---|---|
| Emulator | `floci/floci:2.5.0` |
| Flink | `flink:2.3.0-scala_2.12-java17` + `flink-sql-connector-aws-kinesis-streams:6.0.1-2.0` |
| Spark, main milestones | `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` + `hadoop-aws:3.5.0` + `awssdk bundle:2.35.4` + `analyticsaccelerator-s3:1.3.1` |
| Spark, on the Kinesis page | A choice for the owner, see below |

**The choice for Spark on the Kinesis page**

- **Option A: stay on Spark 4.3.0.** Build the connector jar once from the pinned commit and give it to the learner. Good: one Spark version in the whole project. Bad: the jar is an unreleased snapshot, and it fails on a stream that was split or merged.
- **Option B: a second container with Spark 3.5.9 and the prebuilt connector 1.4.2.** Good: a released jar, and it reads split-and-merged streams correctly. Bad: a second Spark version and 1.8 GB more to download.

Both were tested and both read the stream. Option A is simpler for the learner, but only if rule 1 below is kept.

**Rules for the comparison page**

1. Flink and Spark read a stream that was **never split or merged**. On such a stream both are correct.
2. The split and merge drill is done with the **Python reader** only. Then say why: on this emulator Flink repeats records after a split, and that is an emulator gap, not how Flink works on AWS.
3. Flink SQL cannot show the shard id or the sequence number (connector bug). Show them from Python.

**What the page must say plainly that it cannot show**

- **Throttling and shard limits.** The emulator took 68,915 records/s and 52.7 MB/s on one shard with no error. Real Kinesis allows 1,000 records/s or 1 MB/s per shard. `ProvisionedThroughputExceededException` never comes. Teach it from the AWS documentation.
- **The bill.** Nothing here costs money.
- **Speed.** No number measured here is a number of the real service.
- **Security.** Any key is accepted. No IAM.
- **Real sequence numbers.** They are short here.
- **Shard changes seen by an engine.** Not correct on this emulator (rule 2).
- **Not tested in this spike, so do not claim them:** enhanced fan-out from Flink or Spark, the Kinesis Client Library with its lease table (only plain DynamoDB calls were tested), on-demand mode, data expiring after the retention time, restoring a Flink job from an S3 checkpoint, kinesis-mock.

One more useful step, outside this spike: report the `ListShards` filter gap to Floci. If a later version fixes it, test rule 2 again.

## 7. How to run the spike again

Run from the project folder. Docker must be running. Port used on the laptop: 14566.

```bash
# 0. Jars (1.1 GB) and the Spark 4 connector (built in Docker, about 2 minutes)
spike/download_jars.sh
spike/build_spark4_connector.sh

# 1. Start the emulator
docker compose -f spike/docker-compose.yml up -d
curl -s http://localhost:14566/_floci/health

# 2. Kinesis, S3, DynamoDB with boto3 (makes the stream spike-transactions, split and merged)
uv run --no-project --with boto3 python spike/01_boto3_check.py
uv run --no-project --with boto3 python spike/02_limits_burst.py
uv run --no-project --with boto3 python spike/03_dump_shards.py
uv run --no-project --with boto3 python spike/04_list_shards_filter.py
uv run --no-project --with boto3 python spike/05_make_clean_stream.py     # makes spike-clean, no split

# 3. Flink (results are in the TaskManager .out file)
docker compose -f spike/docker-compose.yml --profile flink up -d flink
sleep 15
docker exec spike-flink /opt/flink/bin/sql-client.sh -f /spike/read_kinesis_clean.sql           # works
docker exec spike-flink bash -c "sleep 20; grep -c '+I' /opt/flink/log/*taskexecutor*.out"       # 20
docker exec spike-flink /opt/flink/bin/sql-client.sh -f /spike/read_kinesis.sql                 # split stream: duplicates
docker exec spike-flink /opt/flink/bin/sql-client.sh -f /spike/read_kinesis_with_metadata.sql   # fails: Row arity
docker exec spike-flink /opt/flink/bin/sql-client.sh -f /spike/read_kinesis_checkpoint_s3.sql   # checkpoints on S3

# 4. Spark
docker compose -f spike/docker-compose.yml --profile spark up -d spark4 spark35
docker exec spike-spark4  /spike/submit_checkpoint_s3.sh        # run it twice: the second run starts at batch 8
docker exec spike-spark35 /spike/submit_read_kinesis.sh       spike-clean s3a://spike-checkpoints/kinesis-job 30
docker exec spike-spark4  /spike/submit_read_kinesis_spark4.sh spike-clean s3a://spike-checkpoints/kinesis-job-spark4 30
docker exec spike-spark35 /spike/submit_read_kinesis.sh       spike-transactions /tmp/ck-split 45    # 40 rows
docker exec spike-spark4  /spike/submit_read_kinesis_spark4.sh spike-transactions /tmp/ck-split 40   # 24 rows, then StackOverflowError
uv run --no-project --with boto3 python spike/07_list_s3.py rate-job/

# 5. Optional: the same checks on MiniStack (port 14567)
docker compose -f spike/docker-compose.yml --profile ministack up -d ministack
AWS_ENDPOINT_URL=http://localhost:14567 uv run --no-project --with boto3 python spike/01_boto3_check.py
uv run --no-project --with boto3 python spike/04_list_shards_filter.py http://localhost:14567

# 6. Stop and remove everything (the images stay)
docker compose -f spike/docker-compose.yml --profile flink --profile spark --profile ministack down -v
```

This compose file gives the emulator no volume. After `down`, the streams and the bucket are gone: run step 2 again before steps 3 and 4.

At the end of this spike all `spike-` containers, the network and the volumes were removed. The images in section 3 were kept.
