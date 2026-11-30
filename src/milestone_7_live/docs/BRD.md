# BRD: Milestone 7, run it live

**Status:** Final; built
**Milestone:** 7 of 7 (see the project [README](../../../README.md#milestones))

> **What this document is.** A business requirements document (BRD) says what the business needs and why, in business words. Read it first, then the [HLD](HLD.md).

## 1. The business problem

Milestone 6 counts every transaction, late or not, one event at a time. It has only run on one laptop, on a quiet day and its drills. Before the payments lead can rely on it every day, four things must be true, and none has been shown:

| What has not been shown | Who is hurt |
|---|---|
| Many people read the dashboard at once. Every read is a query on the store that the job writes to | The payments lead, when the board is slow on the busiest day |
| When the job falls behind, nobody is told. The board shows an old number as if it were new | The person on call, who learns from a customer |
| A sale day: ten times the traffic, with one merchant taking most of it (planted cases 14 and 15) | Everyone, on the one day that matters most |
| Our own bug: a release that counts every refund twice (planted case 16). Fixed, but a day of balances is already wrong | Every customer who had a refund, and finance |

And the third output of the brief has never been built: **the spend alert**, a wallet that spends more than $150 inside five minutes. An alert that comes a minute late is too late to stop the next payment.

## 2. The question to answer

> How much money moved in the last minute, how old is that number, and can I trust it?

At the end of this milestone the learner answers all three, with evidence, on a live system.

## 3. The people

| Who | What they need | What goes wrong if we get it wrong |
|---|---|---|
| 🧑‍💻 The payments lead | A fresh, correct number, on a board that answers at once | A slow or wrong board on a sale day |
| 🚨 The risk team | The spend alert, within seconds, and only for a real overspend | A call to a customer who did nothing wrong, or no call at all |
| 🧰 The person on call | A second board that shows lag, how far behind, freshness and the messages set aside, and an alert that says what fell behind and what to do | A night of guessing |
| 💰 Finance | A way to prove a day's numbers are right after a bug | A day of wrong balances, never repaired |
| 🎓 Learner | To say how a streaming pipeline is served, watched, loaded and repaired | "It works on my laptop" |

## 4. What the business has today, and what it wants

| Today, after milestone 6 | Wanted |
|---|---|
| The board reads the tables the job writes | A pre-added table for the board, never the raw events; a serving store built to scan many rows for other questions, measured next to Postgres |
| No one watches the job | A health board: lag, how far behind, freshness, the dead-letter count (the messages set aside, each with its reason). An alert with what to do. A job's restarts are on the Flink screen |
| Tested on a quiet day | Tested at ten times the traffic, with a hot merchant |
| A bug would be repaired by hand | Fix the code, replay the log, and prove the numbers equal the answer key |
| No spend alert | One alert for W058, the only real overspend, and none for W059 at $149.50 |

## 5. Business rules

| Rule | Decision |
|---|---|
| The spend alert | More than $150.00 of payments by one wallet within any five minutes of event time. Raised once per overspend |
| Freshness promise | The newest minute on the board is less than ten seconds old, in the middle of a normal day |
| When to alert on-call | The job is behind by more than a minute of the stream, or freshness breaks its promise |
| A repair | Replay the events from the log through the fixed code. The result must equal the answer key, not a hand edit |

## 6. What this milestone must deliver

1. The spend alert, from the Flink job: W058 only, compared with the answer key.
2. A serving store, ClickHouse, with the pre-added tables; the same query measured on the raw events and on the pre-added table, in both stores.
3. A health board in Grafana, and an alert that says what fell behind and what to do, shown firing and clearing in a drill.
4. The sale day drill: ten times the traffic for two minutes, one merchant taking most of it. The hot key found, and what adding partitions does to order, measured.
5. The bug drill: refunds counted twice, then fixed by replaying the log, ending equal to the answer key. A nightly batch total, as a second check.
6. The seventh row of the scorecard, and the whole scorecard on one page.

## 7. Scope

This is the last milestone. Work outside the seven milestones is named, not built: data quality gates on the batch side and a warehouse and its models belong to other projects; the comparison with Kinesis is this project's page after this milestone, [kinesis_swap/kafka_and_kinesis.html](../../../kinesis_swap/kafka_and_kinesis.html).

## 8. Success criteria

- Spend alerts: exactly W058, at the moment the answer key says. None for W059.
- Serving: the pre-added table answers faster than the raw events, in both stores, measured.
- Watching: the health board shows lag, how far behind and how fresh; an alert for each of the two rules above. The alert fires when the job is stopped for twenty seconds while the phones keep sending (ten minutes of the stream), and clears when it has caught up. If the sale day does not put the job a minute behind on this laptop, the alert must stay quiet then, and that is said plainly.
- Sale day: lost 0, counted twice 0 at the end; the peak lag and freshness are measured; the hot keys are named, with the busiest copy's share of the work.
- The bug: wrong balances measured; after the replay, the dashboard equals the answer key.

## 9. Assumptions

- All data is fictional and generated. The stream is milestone 6's.
- Everything runs on one laptop: milestone 6's containers, ClickHouse, and the Flink cluster.
