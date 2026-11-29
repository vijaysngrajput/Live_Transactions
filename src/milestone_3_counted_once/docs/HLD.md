# HLD: Milestone 3, every transaction counted once

**Status:** Final; built
**Satisfies:** [BRD](BRD.md)

> **What this document is.** A high-level design (HLD) names the parts of the system, what each part does, and how data moves between them. It gives no exact settings. Read it after the [BRD](BRD.md). The [LLD](LLD.md) then gives the exact detail.

## 1. The pipeline diagram

The same five places as in every milestone. The processor and the store change. The first side strip, the dead-letter queue, is lit.

### Where milestone 2 left it

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>"] --> T["Transport<br/><b>Kafka</b><br/>3 partitions, 2 brokers"]
    T --> R["Processor<br/><b>three readers</b><br/>❌ count, then commit every 50"]:::fault
    R --> S[("Store<br/><b>Postgres</b><br/>❌ cannot tell a repeat")]:::fault --> D["Dashboard<br/><b>Grafana</b>"]
    classDef fault fill:#f6e1dc,stroke:#a23b2a
```

### Where this milestone leaves it

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b><br/>idempotent producer"]:::changed --> T["Transport<br/><b>Kafka</b>"]
    T --> R["Processor<br/><b>three readers</b><br/>retry, set aside, count once"]:::changed
    R --> S[("Store<br/><b>Postgres</b><br/>+ the ids already counted")]:::changed --> D["Dashboard<br/><b>Grafana</b>"]
    R -. "a message that can never be counted" .-> Q["Dead-letter queue<br/><b>a second topic</b>"]:::changed
    Q -. "fixed by a person, sent again" .-> T
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## 2. Why the reader cannot tell a repeat today

The reader of milestone 2 does two writes for every message: it adds the transaction to Postgres, and now and then it tells Kafka how far it has got. The two writes go to two systems. Whatever happens between them, a crash, a rebalance, a store that blinks, the next reader starts at the last thing Kafka was told, and adds again.

There are two ways to make the two writes one:

| Way | How | Covers the payment the app sends twice? |
|---|---|---|
| Keep the offset in the store | Write the count and the offset in one Postgres transaction. Start from the store's offset, not Kafka's | No. The second send is a second message, at a second offset |
| **Keep the id in the store (chosen)** | Write the count and the `transaction_id` in one Postgres transaction. If the id is already there, add nothing | **Yes.** It is the same id |

So this milestone keeps a table of every `transaction_id` counted, and the count and its id are written together, or not at all. A message seen again, for any reason, changes nothing. This is an **idempotent consumer**, and the id is its **dedup key**.

The offset is still committed to Kafka every 50 messages. It no longer decides what is right. It only decides how much a restart reads again.

## 3. The three delivery guarantees

| Guarantee | The reader's order | A crash costs | Run in |
|---|---|---|---|
| At most once | Commit, then count | Transactions lost | Notebook 1, the crash drill |
| At least once | Count, then commit (milestone 2) | Transactions counted twice | Notebook 1, the crash drill |
| Exactly once, as an effect | Count and remember the id in one transaction | Nothing | Notebook 1, and every drill after |

"Exactly once" here is a promise about the **effect** on the store. Messages are still delivered more than once. Each one is counted once.

## 4. Errors that pass, and errors that never will

| Kind | Example | What the reader does |
|---|---|---|
| Passes | The store does not answer. The network drops a connection | Wait, try again, wait longer, try again. Give up after about a minute, and stop with the reason |
| Never will | Not valid JSON. A field is missing. An amount is not a number | Do not try again. Send it to the dead-letter queue with the reason, and go on to the next message |

Trying again needs a wait that grows, a cap, and a limit. Without the wait, a store that is coming back is hit by every reader at once. Without the limit, a reader waits for ever and nobody knows.

Trying again is safe only because the count is idempotent: a try that half worked is tried again, and counted once.

## 5. The dead-letter queue, and putting messages back

The dead-letter queue is a second topic, `transactions.<space>.dlq`. A message goes there as it was, byte for byte, with four facts beside it: the reason, its partition, its offset, and when it was set aside. Then the reader commits past it, and the partition carries on.

A person reads the dead-letter queue. If the message can be fixed, the fixed message is sent to the main topic again, with its wallet as the key. It is counted once, like any other, because the id decides.

## 6. Two more kinds of "once"

| Word | What it stops | Where |
|---|---|---|
| Idempotent producer | A message written twice to Kafka when the sender retries after a lost answer from the broker | The sender. One setting. Kafka gives each sender an id and numbers its messages |
| Kafka transaction | A job that reads from Kafka and writes to Kafka, half done after a crash | Notebook 7 only. It writes per-minute totals to a second topic, and its offsets, as one transaction |

The pipeline's store is Postgres, not Kafka, so a Kafka transaction cannot cover it. That is why the reader keeps the id in Postgres instead. Notebook 7 shows the Kafka transaction, measures it, and says where it applies.

## 7. The parts

| Part | Changes in this milestone |
|---|---|
| Sender | The idempotent producer is switched on |
| Kafka | A second topic: the dead-letter queue |
| Readers | Count and id in one store transaction. Retry with a growing wait. Set aside what can never be counted |
| Store | A third table: every `transaction_id` counted, and when |
| Replay | A new small program: read the dead-letter queue, send a fixed message back |
| Dashboard | Unchanged. The two tables it reads are unchanged |

## 8. Key design decisions

| Decision | Why | What we give up |
|---|---|---|
| The id table, not the offset in the store | It also covers the payment the app sends twice | One more table, and one more insert per transaction |
| Keep ids for the whole stream | The stream is one day. A real system keeps them for as long as a repeat can arrive, then drops them | Disk. The scorecard measures it |
| Commit to Kafka every 50, as before | Correctness no longer depends on it. Fewer network calls | A restart reads up to 50 again, and counts none of them |
| A growing wait: 0.2 s, doubled, at most 5 s, for about a minute | Long enough for a store restart. Short enough that a dead store is reported quickly | A store down longer than a minute stops the readers |
| A message that can never be counted is never retried | Retrying it wastes the minute, and then stops the partition anyway | A person must read the dead-letter queue |

## 9. What this design costs

| Cost | How much |
|---|---|
| Speed | Each transaction is one more insert, in the same store transaction. The scorecard measures transactions a second with and without it |
| Disk | One row per transaction counted |
| Code | Retry, the dead-letter queue and the replay tool. Lines are counted on the scorecard |
| A person | The dead-letter queue must be read. Milestone 7 alerts on it |

## 10. Technology

The same as milestone 2: Kafka 4.4 in KRaft mode on two brokers, Postgres 18, Grafana 13, `confluent-kafka` and `psycopg` in Python. No new container.

## 11. Risks

| Risk | What we do |
|---|---|
| The id table grows for ever | It is one day here. The LLD says how a real system drops old ids |
| A message is broken in a way we did not foresee, and is retried for a minute | Anything that is not a store or network error is treated as "never will" |
| Someone reads "exactly once" as "delivered once" | Every page says: delivered more than once, counted once |
