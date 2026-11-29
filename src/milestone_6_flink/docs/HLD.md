# HLD: Milestone 6, the same job in Apache Flink

**Status:** Draft; being built
**Satisfies:** [BRD](BRD.md)

> **What this document is.** A high-level design (HLD) names the parts and how data moves between them. Read it after the [BRD](BRD.md). The [LLD](LLD.md) gives the exact detail.

## 1. The pipeline diagram

The processor changes again: one Flink job in a Flink cluster, in place of the Spark job.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro v2"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Flink job</b><br/>one event at a time<br/>a watermark per partition"]:::changed
    J --> S[("Store<br/><b>Postgres</b><br/>totals, and the late events")]:::changed --> D["Dashboard<br/><b>Grafana</b>"]
    J -. "checkpoints, savepoints" .-> C["Object store<br/><b>S3</b>"]
    J -. "late events" .-> L["Side output<br/><b>late events</b>"]:::changed
    J -. "never countable" .-> Q["Dead-letter queue"]
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## 2. One event at a time

Spark reads everything that arrived since the last trigger, as one batch. Flink reads each event as it arrives, and passes it from operator to operator at once. A number is as old as the slowest step, not as old as a batch.

## 3. A watermark per partition

Each partition is read by its own source task, and each task keeps its own watermark: the latest event time it has seen, less five minutes. The watermarks are made just after decoding, one per task: they are one per partition while the job runs three copies for three partitions. With two copies, one task reads two partitions, and its watermark follows the newer of the two (notebook 5). An operator that reads from several tasks takes the **lowest** of their watermarks. So one wrong clock in one partition cannot move time for the others, and a partition that falls behind holds time back instead of losing its data.

A partition that goes quiet would hold time back for ever: no minute would ever be closed. After five minutes with no message, Flink marks it **idle**, and stops waiting for it. What it sends after that may be late: it is kept (section 4).

## 4. Late events are kept

Spark drops an event older than its watermark. This job keeps the totals of a minute until the watermark is two hours past the minute's end: the **allowed lateness**, in event time. A late payment is still added to its own minute, and the minute's total is written again. Then an event-time timer lets the totals go. A small flag per minute, kept when the totals go, tells such a minute from a new one: a payment for a minute let go is too late, and is recorded on the side output as not counted, instead of starting the minute again at zero. Every write sets the row to a total held in checkpointed state, never to a total read back from the store, so a restore writes the same totals again. The late payment is also sent to a **side output**: a second output of the same operator, written to its own table. The dashboard is correct, and the late events can be counted.

## 5. A wrong clock is corrected

An event whose `event_time` is more than a minute after its own `sent_time` comes from a wrong clock. The job counts it at `sent_time`, and sends it to a side output of corrected clocks. Its wrong `event_time` never reaches the watermark: it is timed at `sent_time`.

## 6. Keyed state, and timers

The two operators that keep state are **keyed**: the ones before them (decode, the contract, the clock, the timestamps) work on one message at a time. First by wallet: the wallet's state drops a repeated id, keeps the balance, and holds a payment that came too early. Then by minute and category, for the money. Each key has its own state, in the task slot that owns the key.

The wallet comes first, and it is the only key a wallet's events pass through before the balance. A `key_by` sends each event to the task that owns its key, over the network between tasks. Two key_bys on different keys (say the transaction id, then the wallet) mix the order of one wallet's events on their way back together. Seen while this milestone was built, in runs that were not kept: wallets seen below zero that never were.

A payment that would take its wallet below zero is held in the wallet's state, and a **timer** is set five seconds of the stream later (five seconds divided by the speed, when it plays faster). If the top-up arrives first, both are counted, in the order they happened. If the timer fires, the payment is counted alone, and the wallet is below zero for real.

## 7. Checkpoints and savepoints

Every five seconds Flink takes a **checkpoint**: each operator's state, and each source's Kafka offsets, at the same point of the stream, written to S3. A job that fails is started from the last one. A **savepoint** is the same, taken by hand, to stop a job for a new version and start the new one where the old one stopped.

## 8. Writing to the store

Each operator writes the new total of the key it changed: the minute, or the wallet. A write sets the row. After a restore from a checkpoint, the events since that checkpoint are read again, and the same totals are written again: the end result is exactly once.

## 9. The parts

| Part | Changes in this milestone |
|---|---|
| Spark job, its state and its checkpoints | Gone |
| Flink cluster | New: a JobManager and a TaskManager with three task slots, in Docker |
| Flink job | New: PyFlink, the DataStream API |
| Store | A table of late events, and of corrected clocks |
| Sender, Kafka, registry, object store, dashboard | As milestone 5 |

## 10. Key design decisions

| Decision | Why | What we give up |
|---|---|---|
| Flink 2.3.0, in Docker, with Python | A real cluster: the Flink screen, task slots, savepoints | A container image to build, and Python next to Java |
| PyFlink installed in the image, not in the project | It pins older libraries than the rest of the project | The job is started inside the cluster, not from a notebook |
| The DataStream API | Keyed state, timers and side outputs | More code than SQL |
| Keep a minute's state for two hours | A late payment is still added to its minute | Memory: two hours of minutes |
| Idle after five minutes | A quiet partition does not stop time for long | What it sends later is late; it is kept |
| The wallet as the first key | A wallet's events stay in order to the balance | Repeats are dropped per wallet, not per id: the ids a wallet has seen are kept with it |

## 11. Risks

| Risk | What we do |
|---|---|
| Python operators batch their input, which adds latency | The bundle size and time are set small, and freshness is measured |
| A payment more than two hours later than the watermark | Recorded in the late events table, marked not counted; its minute's total is left as it is. None in the stream is that late |
| The flags of minutes let go | One small flag per minute and category is kept for good: about 7,200 a day. In production, a daily clean-up of flags older than a few days |
| A wallet's ids let go after two hours | A repeat that comes more than two hours after the first would be counted again. The app's retries come within seconds; none in the stream is that late |
| The cluster needs memory | Spark does not run in this milestone. Memory is on the scorecard |
