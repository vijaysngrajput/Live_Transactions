# BRD: Milestone 6, the same job in Apache Flink

**Status:** Draft; being built
**Milestone:** 6 of 7 (see the project [README](../../../README.md#milestones))

> **What this document is.** A business requirements document (BRD) says what the business needs and why, in business words. Read it first, then the [HLD](HLD.md).

## 1. The business problem

Milestone 5 puts every payment in the minute it happened. What it cannot do, measured on its scorecard:

| What is wrong, measured in milestone 5 | Who is hurt |
|---|---|
| A payment later than the watermark is **dropped in silence**: two payments forty minutes late (planted case 11) are in no minute at all | The payments lead: money that moved is missing, and nobody is told |
| One partition that falls behind **loses its late messages**: a Spark query keeps one watermark across all its partitions (planted case 12) | The payments lead, and the person on call who sees nothing wrong |
| A phone with a wrong clock is **set aside, not counted** (planted case 13) | The customer whose top-up and payment are not on the dashboard |
| Every number waits for a **micro-batch** | The spend alert, which must fire while the customer is still at the till |

And one question milestone 5 never asked: a payment that **arrives before the top-up that pays for it**. The wallet looks below zero for a moment, and the alert team calls a customer for nothing.

## 2. The question to answer

> How much money moved in the last minute, how old is that number, and can I trust it?

This milestone is about **"can I trust it"** when events are late, out of order, or from a wrong clock, and about **"how old"** when it must be under a second.

## 3. The people

| Who | What they need | What goes wrong if we get it wrong |
|---|---|---|
| 🧑‍💻 The payments lead | Every payment counted, late or not, in its own minute | Money missing from the day, with no error |
| 🚨 The alert team | A number that is fresh, and a wallet that is below zero only when it really is | A call to a customer who did nothing wrong |
| 🧰 The person on call | A job that can be stopped for a new version and started where it was | Hours of numbers counted twice after a deployment |
| 🎓 Learner | To say when to choose Spark and when to choose Flink, with numbers | "Flink is faster" with no measurement behind it |

## 4. What the business has today, and what it wants

| Today, after milestone 5 | Wanted |
|---|---|
| Late beyond the watermark: dropped | Kept, sent to their own output, and the minute corrected |
| One watermark for the whole job | A watermark per partition, and a rule for one that goes quiet |
| A wrong clock: set aside | Counted at the time the phone sent it, and marked |
| A batch every two seconds | One event at a time |
| A checkpoint for restarts | A checkpoint, and a savepoint for a planned stop and a new version |

## 5. Business rules

| Rule | Decision |
|---|---|
| Which minute | The minute of `event_time`, as in milestone 5 |
| A late payment | Never dropped. Added to its own minute, and written to a record of late events |
| A wrong clock | An event more than a minute after its own `sent_time` is counted at `sent_time`, and marked as corrected |
| A payment before its top-up | Held for up to five seconds, waiting for the top-up of the same wallet. Then counted, in order |
| A quiet partition | After five minutes with no message, it no longer holds the watermark back. What it sends later is late, and kept |

## 6. What this milestone must deliver

1. One Apache Flink job, in a real Flink cluster, in place of the Spark job. It reads the same Avro.
2. Lost **0** on a quiet day, where milestone 5 lost 4: the late payments kept, the wrong clock corrected.
3. The quiet partition: lost **0**, where milestone 5 dropped some.
4. A payment that arrives before its top-up: wallets seen below zero **0**, with keyed state and a timer.
5. A savepoint: the job stopped for a new version, and started from it, with lost and counted twice as a quiet day.
6. The freshness measured: one event at a time against a micro-batch.
7. The sixth row of the scorecard, next to the fifth: when to choose Spark, and when Flink.

## 7. Scope

| Not yet | Arrives in |
|---|---|
| A serving store for many readers, and alerts when the job falls behind | Milestone 7 |
| Ten times the traffic, and one merchant that takes most of it. The answer key gives planted case 14 a first sighting in milestone 6; it is not built here, and milestone 7 shows it and fixes it | Milestone 7 |

## 8. Success criteria

- Quiet day: lost **0**, counted twice **0**, wrong minute **0**.
- Planted case 11: both late payments counted in their own minutes, and in the record of late events.
- Planted case 12: lost **0**.
- Planted case 13: both of W102's messages counted, at the time they were sent.
- A payment before its top-up: wallets seen below zero **0**; without the hold, measured above 0.
- Stop with a savepoint and start again: lost **0**, counted twice **0**.

## 9. Assumptions

- All data is fictional and generated. The stream is milestone 5's.
- Flink runs in Docker: one JobManager and one TaskManager with three task slots, on one laptop.
- The checkpoints and savepoints are in the emulated S3 of milestone 5.
