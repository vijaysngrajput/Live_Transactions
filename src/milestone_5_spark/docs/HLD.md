# HLD: Milestone 5, time, with PySpark Structured Streaming

**Status:** Draft; being built
**Satisfies:** [BRD](BRD.md)

> **What this document is.** A high-level design (HLD) names the parts and how data moves between them. Read it after the [BRD](BRD.md). The [LLD](LLD.md) gives the exact detail.

## 1. The pipeline diagram

The processor changes: one Spark job in place of three Python readers. The third side strip, state and checkpoints, is lit.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro v2"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Spark job</b><br/>event time, watermark, state"]:::changed
    J --> S[("Store<br/><b>Postgres</b><br/>totals, once per batch")]:::changed --> D["Dashboard<br/><b>Grafana</b>"]
    J -. "state and offsets" .-> C["Checkpoint<br/><b>object store (S3)</b>"]:::changed
    J -. "never countable" .-> Q["Dead-letter queue"]
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## 2. Event time and processing time

| Time | What it is | Used for |
|---|---|---|
| Event time | When the payment happened: the phone's `event_time` | The minute it is counted in, from this milestone |
| Processing time | When the job sees the message | Nothing in the answer. Only how fresh the answer is |

## 3. Windows

A **window** groups events by event time. This job uses a **tumbling** window of one minute: every payment belongs to exactly one minute. Sliding windows (overlapping) and session windows (closed by a gap) are shown in the lab.

## 4. The watermark

The job cannot wait for ever for a late event. The **watermark** is the latest event time it has seen, less five minutes. A window is open until the watermark passes it. An event older than the watermark is dropped.

| The event | How late | What happens |
|---|---|---|
| A phone four minutes offline (case 10) | 4 minutes | Inside the watermark: counted in its own minute |
| A phone forty minutes offline (case 11) | 40 minutes | Past the watermark: dropped, and nobody is told |
| A phone whose clock is two hours ahead (case 13), with no clock rule | It looks two hours early | It moves the watermark two hours ahead, for everyone. Every honest event after it is "late" |
| The same, with the clock rule (the job as built) | | Set aside in the dead-letter queue, with the reason. It never reaches the watermark, and it is not counted |

A Spark query keeps one watermark across all the partitions it reads: the latest event time of any of them, less five minutes. That is why one wrong clock in one partition hurts every partition. It is also why a quiet partition (case 12) does not stop it: the other partitions move it on, and the quiet partition's messages that arrive later are dropped. Milestone 6's Flink keeps a watermark per partition, and takes the lowest.

The watermark a batch uses is the one computed after the batch before it. So the steps the job reads in matter: after a restart with a long backlog, the backlog is read in one big batch, the watermark moves in one big step, and payments more than five minutes late can still be counted. Measured: with the store down for twenty seconds, lost 2 where a quiet day loses 4.

## 5. State, and the checkpoint

The job remembers two things between batches: the sums so far, per minute and per wallet, and the ids it has seen inside the watermark. That is its **state**. The ids and the minutes are forgotten once the watermark has passed them; the wallets are one row each, kept for good. Around each micro-batch it writes its **checkpoint** to an object store: before the batch, the Kafka offsets it will read; after it, its state and a commit. A job that stops, on this machine or another, starts again from the checkpoint.

The job is three queries in one Spark application: money per minute, wallets, and the dead-letter queue. Each has its own checkpoint folder. The two counting queries each have their own state and their own watermark; the dead-letter query keeps no state and has no watermark. Run on the same stream, the two watermarks follow the same data, but they are not one watermark.

The repeat check no longer asks Postgres. `dropDuplicatesWithinWatermark` keeps the ids in the job's own state. The cost is memory: for the ids, bounded by the watermark.

## 6. Writing to the store

The job writes in **micro-batches**: one every two seconds. In **update** output mode, a batch carries only the rows that changed, with their totals. A write sets each row to its total. Write a batch twice after a crash, and the row is the same: an idempotent write per batch.

## 7. The parts

| Part | Changes in this milestone |
|---|---|
| Sender | Writes Avro version 2, as milestone 4 |
| Spark job | New: replaces the three readers |
| Object store | New container: an emulated S3, for the checkpoints |
| Store | Totals written per batch; no table of ids |
| Registry, dead-letter queue, dashboard | As milestone 4 |

## 8. Key design decisions

| Decision | Why | What we give up |
|---|---|---|
| Spark 4.3, on the laptop, three local workers | One worker per partition; no cluster to run | A cluster's own failures are not shown |
| A five-minute watermark | Keeps the four-minute-late phone | A minute is only final five minutes later. Forty minutes late is dropped |
| A clock rule in the contract | One wrong clock must not move time for everyone | Its events are set aside, not counted |
| Update mode, writes that set totals | Fresh rows every batch, safe to repeat | A row can change after it is shown |

## 9. What this design costs

| Cost | Measured on the scorecard |
|---|---|
| Freshness | Seconds, where milestone 4 was under one: a batch every two seconds |
| Memory | The JVM of Spark, and the object store |
| Events past the watermark | Dropped in silence |

## 10. Risks

| Risk | What we do |
|---|---|
| A late event is dropped and nobody knows | Counted as lost on every page. Milestone 6 keeps it |
| The two counting queries cut their batches differently, and drop a late event from one table but not the other | Not seen on the fixed stream: the pages compare both tables with the answer key. One query that writes both tables would rule it out |
| The checkpoint is lost | The job starts from nothing and rereads the topic: it is kept for ever here |
| Another Spark on the laptop | The job always uses PySpark's own Spark, not `SPARK_HOME` |
