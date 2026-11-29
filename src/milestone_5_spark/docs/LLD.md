# LLD: Milestone 5, time, with PySpark Structured Streaming

**Status:** Draft; being built
**Satisfies:** [HLD](HLD.md)

## 1. Files

```
src/milestone_5_spark/
  marigold_pipeline/
    config.py        Kafka, the store, the registry, the object store; the watermark; a space
    schemas.py       milestone 4's schemas and contract, and the clock rule
    registry.py      as milestone 4
    sender.py        Avro version 2, as milestone 4
    kafka_tools.py   topics and the dead-letter queue, as milestone 4
    objectstore.py   the checkpoints: make the bucket, forget a space's checkpoints
    store.py         two tables; writes that set totals
    job.py           the Spark job: three queries
    pipeline.py      one run of the stream, five minutes at a time, with a drill
    measure.py       fresh, fast, cost and effort
    flow_data.py     the pages' numbers
    __main__.py      the commands
  notebooks/  tests/  docs/
```

## 2. The containers and Spark

`docker compose --profile m5 up -d`: milestone 4's five containers and `marigold-s3`, Floci 2.5.0 on port 4566. Spark is PySpark 4.3.0 on the laptop, `local[3]`, Java 17, with the packages `spark-sql-kafka-0-10_2.13:4.3.0`, `spark-avro_2.13:4.3.0` and `hadoop-aws:3.5.0`. `job.py` sets `SPARK_HOME` to PySpark's own folder.

## 3. The job (`job.py`)

| Step | How |
|---|---|
| Read | `readStream.format("kafka")`, `startingOffsets` earliest |
| Decode | The first byte must be 0; then `from_avro` of the bytes after the five-byte header, with schema version 2, `PERMISSIVE` |
| The contract | Milestone 4's four rules, as Spark expressions, and the clock rule: `event_ts > sent_ts + 60 seconds` |
| Set aside | A message with a reason is written to the dead-letter topic with headers `reason`, `partition`, `offset` |
| Event time | `event_ts = to_timestamp(event_time)`, `withWatermark("event_ts", "5 minutes")` |
| Repeats | `dropDuplicatesWithinWatermark(["transaction_id"])` |
| Money per minute | `groupBy(window(event_ts, "1 minute"), merchant_category)`, count and sum of payments |
| Wallets | `groupBy(wallet_id)`, sum of the signed amounts and count |
| Write | `foreachBatch`, update mode: each row set to its total in Postgres |

Three queries, each with its checkpoint at `s3a://marigold-checkpoints/<space>/<query>`: `minutes`, `wallets`, `aside`. `minutes` and `wallets` each have their own state and watermark; `aside` keeps no state. The pages show the `minutes` query's watermark.

## 4. One run (`pipeline.py`)

The stream is sent five minutes of its own clock at a time. After each five minutes, `processAllAvailable()` on every query. The watermark moves after each batch, as on a real day.

| Drill | What happens | Wanted |
|---|---|---|
| none | A quiet day | Wrong minute 0, counted twice 0, lost 4 explained |
| `--naive-clock` | The clock rule is off | Hundreds lost: at 12:10 the watermark jumps to 14:05, the phone's 14:10 less five minutes |
| `--drill stop-the-job` | Stopped at 12:20, started again | The same as a quiet day |
| `--drill crash-a-write` | One batch's write fails half way | Counted twice 0 |
| `--drill a-broken-message` | One message is cut off: it has no schema | Set aside 1, with its reason |
| `--drill a-quiet-partition` | Partition 0 gets nothing from 12:40 to 12:50, then all of it at once | Some of its messages dropped: older than the watermark when they arrive |

## 5. Tests

| File | Proves |
|---|---|
| `test_job.py` | The contract and the clock rule, on small DataFrames |
| `test_pipeline.py` | Planted cases 10 (fixed), 11, 12 and 13 (seen), the stop, the crash and the broken-message drills |
| `test_drills.py` | The store stopped for twenty seconds, on real time |
| `test_flow_page.py`, `test_notebook_parity.py`, `test_words.py` | The pages, the notebooks, the words |

## 6. What is still wrong

The answer comes in small batches, so freshness is counted in seconds. A very late event is dropped with no record of it. One phone with a wrong clock would move the watermark for everyone, and the clock rule only sets it aside. Milestone 6.
