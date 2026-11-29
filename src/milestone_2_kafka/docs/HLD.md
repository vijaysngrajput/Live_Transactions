# HLD: Milestone 2, Kafka: one log, many readers

**Status:** Final; built
**Satisfies:** [BRD](BRD.md)

> **What this document is.** A high-level design (HLD) names the parts of the system, what each part does, and how data moves between them. It gives no exact settings. Read it after the [BRD](BRD.md). The [LLD](LLD.md) then gives the exact detail.

## 1. The pipeline diagram

The same five places as in every milestone. Three of them change here.

### Where milestone 1 left it

The fault is marked where it happens.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>"] --> T["Transport<br/><b>a file: events.log</b><br/>❌ one file, one disk"]:::fault
    T --> R["Processor<br/><b>one reader</b><br/>❌ cannot be shared"]:::fault --> S[("Store<br/><b>SQLite</b>")] --> D["Dashboard<br/><b>a printed table</b>"]
    subgraph SIDE["Side strips: none yet"]
        direction LR
        Q["Dead-letter queue"]:::notyet ~~~ G["Schema registry"]:::notyet ~~~ C["State and checkpoints"]:::notyet ~~~ M["Monitoring"]:::notyet
    end
    classDef fault fill:#f6e1dc,stroke:#a23b2a,stroke-width:2px,color:#1d2327
    classDef changed fill:#dcefe9,stroke:#0f6b5c,stroke-width:2px,color:#1d2327
    classDef notyet fill:none,stroke:#9aa4ab,stroke-dasharray:4 3
```

### Where this milestone leaves it

The changed places are highlighted.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b><br/>key = the wallet"] --> T["Transport<br/><b>Kafka</b><br/>1 topic, 3 partitions,<br/>2 brokers"]:::changed
    T --> R["Processor<br/><b>three readers</b><br/>in one consumer group"]:::changed --> S[("Store<br/><b>Postgres</b>")]:::changed --> D["Dashboard<br/><b>Grafana</b>"]:::changed
    subgraph SIDE["Side strips: none yet"]
        direction LR
        Q["Dead-letter queue"]:::notyet ~~~ G["Schema registry"]:::notyet ~~~ C["State and checkpoints"]:::notyet ~~~ M["Monitoring"]:::notyet
    end
    classDef fault fill:#f6e1dc,stroke:#a23b2a,stroke-width:2px,color:#1d2327
    classDef changed fill:#dcefe9,stroke:#0f6b5c,stroke-width:2px,color:#1d2327
    classDef notyet fill:none,stroke:#9aa4ab,stroke-dasharray:4 3
```

## 2. Kafka is the file of milestone 1, with four things added

You built a log with a file. Kafka is that log, run as a service. Each thing it adds answers one line of "still wrong".

| Still wrong in milestone 1 | What Kafka adds | Its word |
|---|---|---|
| One file on one disk | The log is kept on two servers. If one stops, the other carries on | **Broker**, **replication** |
| It cannot be made faster | The log is split into three logs. Three readers take one each | **Topic**, **partition** |
| A second reader counts every line again | Readers join a named group. Kafka gives each partition to one reader of the group | **Consumer group** |
| A second team cannot read it | Another group has its own place in the same log | **Offset**, kept per group |
| The file only grows | A topic has a rule for how long it keeps messages | **Retention** |

| Milestone 1 | Milestone 2 |
|---|---|
| `events.log` | A partition of the topic `transactions` |
| The place: a number of bytes | The offset: a number of messages |
| `reader.place`, a file of our own | Kafka keeps the offset for the group |
| "Save the place" | "Commit the offset" |
| "How many lines behind?" | **Lag** |

## 3. One topic, three partitions, and the key

```mermaid
flowchart LR
    S["sender"] -- "key W090" --> P2
    S -- "key W011" --> P1
    S -- "key W106" --> P0
    subgraph TOPIC["topic: transactions"]
        P0["partition 0<br/>offsets 0, 1, 2, …"]
        P1["partition 1"]
        P2["partition 2"]
    end
    P0 --> R1["reader 1"]
    P1 --> R2["reader 2"]
    P2 --> R3["reader 3"]
    R1 & R2 & R3 --> ST[("Postgres")]
```

A partition is one log. **Order is kept inside a partition, and nowhere else.** Three readers read three partitions at three different speeds, so nobody can say which of two messages in two partitions is counted first.

So the sender must put everything that needs an order into the same partition. It does that with a **key**: Kafka applies one fixed rule to the key and gets the number of a partition. The same key always gives the same partition.

The key here is the wallet. That is the business rule of the BRD: one wallet in order, two wallets in any order.

| The sender | One wallet's messages | What the customer sees |
|---|---|---|
| With no key | Spread over all three partitions | A payment counted before the top-up that paid for it. 99 wallets below zero |
| With the wallet as the key | Always in one partition | The right order, whatever the readers do |

## 4. A group of readers, and what a rebalance does

Readers with the same group name share the partitions. When a reader joins, leaves or dies, Kafka hands the partitions out again. That is a **rebalance**.

```mermaid
sequenceDiagram
    autonumber
    participant A as Reader A
    participant K as Kafka
    participant B as Reader B
    Note over A: has all three partitions.<br/>Counted 762. Committed 750
    B->>K: I join the group
    K->>A: give your partitions back
    K->>A: you keep partitions 0 and 1
    K->>B: you get partition 2
    Note over A,B: both start from the last commit: 750
    Note over A,B: the 12 messages after it are counted again
```

A rebalance is what makes the group safe: a dead reader's partition goes to a living one. It is also a new way to count twice. Whatever was counted and not yet committed is read again, by whoever now has the partition.

## 5. The offset, and when to commit it

The reader still does two things: it counts, and it tells Kafka how far it is. The second is now a call over the network, so it is not done for every message.

| When the reader commits | What a crash costs | What it costs in speed |
|---|---|---|
| After every message | 1 message counted twice | A network call for every message |
| After every 50 messages | Up to 50 counted twice | One call in fifty. This milestone |
| Before it counts ("automatic", on a timer) | Messages that were fetched and never counted are lost | Cheap, and dangerous |

This is the same choice as the two lines of milestone 1. The fault is now bigger: one crash was one transaction, and now it is up to fifty.

## 6. Two brokers, and `acks`

Every partition has two copies, one on each broker. One copy is the **leader**: the sender and the readers talk to it. The other follows.

`acks` is what the sender waits for before it calls a message sent.

| `acks` | The sender waits for | If the leader dies just after |
|---|---|---|
| `0` | Nothing | The message may be gone |
| `1` | The leader | The message may be gone: the follower did not have it yet |
| `all` | Every copy that is in step. This milestone | The message is on the other broker |

Two brokers on one laptop are a lesson, not a safety. They show what happens when a broker stops. A real cluster has three or more, on separate machines.

## 7. The parts

| Part | What it does | Does not do |
|---|---|---|
| **Sender** | Sends each message to the topic, with the wallet as its key | Know who reads it |
| **Kafka** | Keeps the three partitions on two brokers. Keeps each group's offsets | Look inside a message |
| **Reader** | Reads the partitions Kafka gave it, counts, commits every 50 | Ask if it has seen a transaction before |
| **Store** | Postgres. The two tables, and the lowest balance of every wallet | Know which transactions it has counted |
| **Dashboard** | Grafana. Reads the two tables every five seconds | See a message |
| **Compare script**, **drills** | Given, as before | |

## 8. Key design decisions

| Decision | Reason |
|---|---|
| Kafka with no ZooKeeper | It is how Kafka runs today. One of the two brokers is also the controller |
| The key is the wallet | It is the only order the business needs |
| Three partitions | Enough to show sharing and order. Small enough to draw |
| The readers commit by hand, every 50 messages | Automatic commit hides the two lines. By hand, the learner sees where a crash falls |
| A reader commits only what it has counted | A reader may have fetched 200 messages and counted 30. Committing all 200 would lose 170 |
| The store remembers each wallet's lowest balance | A wrong order leaves no trace in a final balance. It does leave one here |
| In the drills each reader has one fixed partition | Which reader gets which partition changes from run to run in a real group. Fixed partitions give everybody the same numbers. One drill and one notebook use a real group |
| Postgres replaces SQLite | Three readers write at once, and Grafana reads. SQLite is one file for one program |
| The topic keeps messages for ever | The stream is dated 27 November 2026. Kafka judges age by the message's own time, so a normal topic would delete this stream as too old |

What was not chosen:

| Not chosen | Why |
|---|---|
| A fourth partition "for later" | Adding partitions later moves keys to other partitions. That is a lesson of milestone 7 |
| One partition, to keep all order | Then one reader does all the work. It is milestone 1 again |
| The merchant as the key | It keeps a shop in order, which nobody needs, and puts a wallet's top-up and payment in different partitions |
| Automatic commit | It can lose messages, and the learner cannot see why |

## 9. What this design costs

| Cost | What happens | Fixed in |
|---|---|---|
| More to run | Four containers, where there were none. The scorecard gives the memory | Not fixed. It is the price |
| A crash counts more twice | Up to 50 per crash, where it was 1 | Milestone 3 |
| A rebalance counts twice | 12 in the drill | Milestone 3 |
| The app sends a payment twice | It is counted twice, on every run | Milestone 3 |
| One broken message | Its partition stops for ever. A third of the dashboard freezes | Milestone 3 |
| The minute is still the minute of arrival | Five payments in the wrong minute | Milestones 5 and 6 |

## 10. Technology

Apache Kafka 4.4.0 (two brokers, no ZooKeeper), PostgreSQL 18.7, Grafana 13.3.2, all in Docker. The Python client `confluent-kafka` 2.16 and `psycopg` 3.3. The versions are pinned in `docker-compose.yml` and `uv.lock`.

**Docker is new in this milestone.** The [README](../README.md#set-up) installs it click by click.

## 11. Risks

| Risk | Handling |
|---|---|
| A real consumer group is not the same from run to run | Numbers for "correct" come from readers with fixed partitions. The real group is used where the lesson is the group itself |
| Docker is hard to install, and heavy | Click-by-click steps, a proof after each, and the likely errors. Milestone 1 stays free of Docker |
| Kafka on a laptop is slow to start | Every command first checks that Kafka answers, and says what to type if it does not |
| A learner's own run spoils a test, or a test spoils theirs | Every run has its own topic, group and schema |
