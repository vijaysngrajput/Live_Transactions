# BRD: Milestone 5, time, with PySpark Structured Streaming

**Status:** Draft; being built
**Milestone:** 5 of 7 (see the project [README](../../../README.md#milestones))

> **What this document is.** A business requirements document (BRD) says what the business needs and why, in business words. Read it first, then the [HLD](HLD.md).

## 1. The business problem

Milestone 4 counts every transaction once, in a shape both teams agreed on. Two things are still wrong, and the payments lead has seen both.

| What is wrong, measured in milestone 4 | Who is hurt |
|---|---|
| Money is put in the minute a message **arrives**. A phone that was offline for four minutes sends three payments at 12:18: three minutes are too low, one is too high. **5** payments are in the wrong minute on every run since milestone 1 | The payments lead, who reads money per minute |
| Every check is a call to Postgres: is this id counted? Then add it. **One call per transaction**: with 30,000 messages waiting, one reader counts 1,499 a second, where the same reader without the check counts 1,889 (the scorecard, milestone 4) | The person who must make it keep up on a sale day |
| What the readers remember lives in Python processes and in Postgres. Nothing else can carry on their work | The person on call when a machine is replaced |

## 2. The question to answer

> How much money moved in the last minute, how old is that number, and can I trust it?

This milestone is about **"in the last minute"**: the minute the money really moved, not the minute the message came in.

## 3. The people

| Who | What they need | What goes wrong if we get it wrong |
|---|---|---|
| 🧑‍💻 The payments lead | Each payment in the minute it happened | A dip and a spike that never happened |
| 🧰 The person on call | A job that stops and starts again where it was, on any machine | Hours of numbers counted twice or missed after a restart |
| 🎓 Learner | To explain event time, windows, the watermark, state and checkpoints | "We use Spark" with no answer to "what about late data?" |

## 4. What the business has today, and what it wants

| Today, after milestone 4 | Wanted |
|---|---|
| The minute a message arrived | The minute the payment happened (event time) |
| An id check in Postgres for every transaction | Repeats dropped in the job's own state, next to the key; one write per batch |
| State in Python processes | State checkpointed to object storage: any machine can carry on |
| No rule about clocks | A phone with a wrong clock cannot move the job's sense of time |

## 5. Business rules

| Rule | Decision |
|---|---|
| Which minute | The minute of `event_time`: when the phone says it happened |
| How long to wait for a late payment | Five minutes, in the stream's own time (the watermark). A phone four minutes offline is counted in its own minute |
| A payment later than that | Not counted in its minute. In this milestone it is dropped. Milestone 6 keeps it. The watermark a batch uses comes from the batch before it, so after a long pause a late payment can slip in: measured, and shown on the scorecard |
| A wrong clock | An event cannot happen after it was sent. More than a minute ahead of its own `sent_time`: set aside, with the reason |

## 6. What this milestone must deliver

1. One Spark Structured Streaming job in place of milestone 4's three readers, reading the same Avro.
2. Wrong minute **0**, where it was 5.
3. Counted twice **0**: repeats dropped inside the watermark, in the job's state.
4. A job that is stopped, or whose write crashes half way, and starts again from its checkpoint: counted twice **0**, and lost the same as a quiet day. A store that is down for a while is also survived with counted twice 0; there the job reads the backlog in one big batch, so lost can be lower than on a quiet day, never higher.
5. The wrong clock shown: without the rule, how much the watermark throws away. With the rule, the two events set aside.
6. The price, measured: freshness in seconds, the speed, the memory, and what is still dropped in silence.
7. The fifth row of the scorecard, with every number measured, except the cloud price, which is an estimate.

## 7. Scope

| Not yet | Arrives in |
|---|---|
| Keeping events that are later than the watermark, and correcting their minute | Milestone 6 |
| A fresher answer than a micro-batch every few seconds | Milestone 6 |
| An alert when the job falls behind | Milestone 7 |

## 8. Success criteria

- Quiet day: wrong minute **0**, counted twice **0**.
- Lost is not 0, and every one is explained: the two payments forty minutes late (planted case 11), dropped past the watermark, and the two events of the phone whose clock is two hours ahead (planted case 13), set aside by the clock rule.
- Without the clock rule, the same day loses hundreds of transactions: the number is measured and shown.
- Stop the job at 12:20 and start it again: the same numbers as a quiet day.
- A write that crashes half way and is done again: counted twice **0**.

## 9. Assumptions

- All data is fictional and generated. The stream is milestone 4's, written in schema version 2.
- Everything runs on one laptop: milestone 4's containers, an emulated S3 for the checkpoints, and Spark on the laptop itself.
- The emulated S3 is a copy of S3's interface, not S3. No number measured on it is a number of the real service.
