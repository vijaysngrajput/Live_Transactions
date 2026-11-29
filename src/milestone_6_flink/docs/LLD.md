# LLD: Milestone 6, the same job in Apache Flink

**Status:** Draft; being built
**Satisfies:** [HLD](HLD.md)

## 1. Files

```
docker/flink/Dockerfile         Flink 2.3.0, Python 3.12 and PyFlink 2.3.0, the Kafka connector, S3 for checkpoints
src/milestone_6_flink/
  marigold_pipeline/
    config.py        the places, on your computer and inside the cluster; the watermark, the clock rule, the hold
    schemas.py       milestone 5's schemas, contract and clock rule
    registry.py      sender.py  kafka_tools.py  objectstore.py   as milestone 5
    job.py           the Flink job: it runs inside the cluster
    flink.py         start, watch and stop the job from your computer, through the Flink REST API
    store.py         the tables, and reading the side outputs back
    pipeline.py      one run of the stream at thirty times real speed, with a drill
    measure.py       fresh, fast, cost and effort
    flow_data.py     the pages' numbers
    __main__.py      the commands
  milestone_6_flow.html  milestone_6_recap.html   the pages: flow_data.py writes their numbers
  README.md  pytest.ini
  notebooks/         six notebooks, and lab_helpers.py, the helpers they share
  tests/  docs/
```

## 2. The cluster

`docker compose --profile m6 up -d`: milestone 5's containers and two more. `marigold-flink-jm`, the JobManager, serves the Flink screen on port 8081. `marigold-flink-tm`, the TaskManager, has three task slots. Both mount the milestone's folder read-only at `/opt/marigold`. The job is started with `flink run -d -py /opt/marigold/marigold_pipeline/job.py -pyfs /opt/marigold` inside the JobManager's container, with these settings:

| Setting | Value | Why |
|---|---|---|
| `parallelism` | 3 | One source task per partition |
| checkpoint interval | 5 s, exactly-once | The state and the offsets, at the same point |
| `execution.checkpointing.dir` | `s3://marigold-checkpoints/<space>/flink` | In the object store |
| `python.fn-execution.bundle.size`, `.time` | 1 record, 5 ms | Python operators hand records over at once |
| `--idle-seconds` | 300 on real time; 10 when the stream plays 30 times faster; 0 (`--no-idle`) never | Five minutes of the stream with nothing, and a partition is idle |
| `--hold-seconds` | 5 on real time; 5 divided by the speed when it plays faster | How long a payment waits for its top-up |
| `--parallelism` | 3 | Copies of each operator. Notebook 5 starts a savepoint with 2 |
| `--trust-clock`, `--no-hold` | off | The drills with no clock rule, and with no hold |
| `--trace` | off | Writes when each payment was counted, for the freshness measure |
| `restart-strategy` (in `flink.py`'s settings) | fixed delay, 2 s, 100 attempts | When the TaskManager is back (the drill starts its container again), Flink restarts the job's tasks from the last checkpoint by itself |
| `execution.checkpointing.savepoint-dir` | `s3://marigold-checkpoints/<space>/flink/savepoints` | Where a stop with a savepoint writes it |

## 3. The job (`job.py`)

| Operator | Keyed by | State | What it does |
|---|---|---|---|
| Kafka source | | the offsets | Reads the bytes of each message; one task per partition |
| Decode, the contract, the clock | | none: the schemas it fetched are kept in memory, not in a checkpoint | Avro after the five-byte header; milestone 4's contract; an `event_time` more than 60 s after `sent_time` is replaced by `sent_time`, and sent to the side output of corrected clocks. A message that breaks a rule goes to the dead-letter queue |
| Timestamps and watermarks | | | Event time; a watermark of five minutes per task; idle after five minutes with nothing |
| Wallets | wallet | the ids seen, for two hours; balance, count, lowest; the payments held | Drops a repeated id. A payment that would take the wallet below zero waits up to 5 s of the stream for a top-up, with a processing-time timer (`--hold-seconds`: 5 s divided by the speed). Sets the wallet's row, and sends each counted event on, in order |
| Payments only | | | A filter: top-ups and refunds stop at the wallet |
| Money per minute | minute, category | payments and cents, until the watermark is two hours past the minute; a flag that the minute was seen, kept | Adds the payment to the total in its state, and sets the row. A payment for a minute let go: to the side output of late events, with `counted: false`, and the row is left as it is. An event-time timer at the end of the minute plus two hours lets the totals go. Older than the watermark: also to the side output of late events. A timer at the end of the minute marks it closed |
| Late events, Corrected clocks | | | Write the two side outputs to the tables `late_events` and `corrected_clocks` |
| Dead-letter queue | | | A Kafka sink to `transactions.<space>.dlq`, at least once: each message set aside, with its reason |

The source, decode, the watermarks, Wallets and Money per minute each have a `uid`, so a savepoint finds their state again in a new version of the code.

## 4. One run (`pipeline.py`)

The stream is sent at 30 times real speed: three minutes of sending, about three and a half with the job's start and the last writes. The two rules counted on the computer's clock are divided by the same speed: a partition is idle after 10 s (five minutes of the stream), and a payment waits for its top-up a sixth of a second (five seconds of the stream). The allowed lateness is in event time, so the speed does not change it. The ids a wallet has seen are kept two hours of the computer's clock, not scaled: longer than any run. At 60 times the speed, idle after 5 s, a busy computer stalled a partition long enough to be called idle, and its next messages came late. That was seen while the milestone was built, in runs that were not kept: 30 is the speed at which every drill comes out as the answer key says.

| Drill | What happens | Wanted |
|---|---|---|
| none | A quiet day | Lost 0, counted twice 0, wrong minute 0 |
| `--trust-clock` | No clock rule | One partition's watermark jumps; the others hold time back. Nothing lost; W102's payment in a wrong minute |
| `stop-with-a-savepoint` | At 12:20 stopped with a savepoint, a new job started from it | Lost 0, counted twice 0 |
| `kill-the-taskmanager` | At 12:20 the TaskManager is killed | Restored from the last checkpoint. Counted twice 0 |
| `a-quiet-partition` | Partition 0 quiet from 12:40 to 12:50 | Lost 0. Minutes keep closing; with `--no-idle` they stop |
| `a-payment-before-its-top-up` | W090's payment of 12:12:04 sent before its top-up of 12:12:03 | Wallets below zero 0; with `--no-hold`, 1: W090 at -$34.60, planted case 3's balance |
| `a-broken-message` | One message has no schema | Set aside 1 |
| `drills.stop_the_store`, `drills.stop_the_broker` | The stream at thirty times real speed; Postgres, then broker 2, stopped for twenty seconds of the computer's clock | Lost 0, counted twice 0 |

## 5. Tests

| File | Proves |
|---|---|
| `test_pipeline.py` | The wanted result of each `play` drill above, against the answer key and the planted cases: a quiet day; cases 11 to 13 (late payments kept, W102 counted in 12:26); no clock rule (only case 11's payments late, so the jump stayed in one partition); the savepoint (the new job restored from it); the quiet partition, with idleness and without, and nothing sent to partition 0 meanwhile; the killed TaskManager (restored from a checkpoint); the broken message; the hold, and W090 at case 3's balance without it |
| `test_drills.py` | The store, then broker 2, stopped for twenty seconds while the stream plays |
| `test_flow_page.py`, `test_notebook_parity.py`, `test_words.py` | The pages, the notebooks, the words |

## 6. What is still wrong

It has only run on one laptop, on a quiet day and its drills. Nobody is told when it falls behind, and nobody has seen ten times the traffic. Milestone 7.
