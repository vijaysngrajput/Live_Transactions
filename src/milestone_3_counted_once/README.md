# Milestone 3: Every transaction counted once

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete.

This folder is self-contained. Nothing in it imports from another milestone. **It needs Docker**, the same containers as milestone 2.

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_flow.html)**. Nothing to install. It first breaks milestone 2's pipeline four ways (a restart, a payment sent twice, a store that goes down, a broken message), then shows the fix, the proof, and what it costs. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_recap.html).

[![The flow page of milestone 3: a reader crashes and starts again, and everything since its last commit is counted twice. Click to open the live page](../../images/m3_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_flow.html)

## What was still wrong

Milestone 2 ended with this line:

> After any restart some transactions are counted twice. And one broken message stops its partition for ever.

## Why this milestone exists

Milestone 2 is right on a quiet day. A normal day breaks it in four ways, and the flow page plays each one on milestone 2's pipeline before the fix appears:

| The problem | Milestone 2, measured | What it asks for | The word | Milestone 3, measured |
|---|---|---|---|---|
| **A reader restarts** | Three crashes: 63 counted twice. A reader joins: 13 | The store must know what it has counted | **Idempotent consumer**, **dedup key** | 0 counted twice. The messages still came again, 63 of them, and changed nothing |
| **The app sends a payment twice** | Counted twice. Wallet `W011` is $15.95 short | The id decides, not the message | **Dedup key** | Counted once |
| **The store goes down** | 91 counted twice, readers restarted by hand | Wait and try again, safely | **Retry with backoff** | Postgres down for 23.3 seconds: lost 0, counted twice 0, no restart by hand |
| **One broken message** | 254 never counted | Set it aside, and go on | **Dead-letter queue**, **replay** | 1 set aside, fixed, sent again, counted once: never counted 0 |

All four are one problem: the reader could not tell a transaction it had already counted from a new one. And the broken message adds a second: one bad message stopped all good ones behind it.

**What you build:** a reader that checks each message, counts it and remembers its `transaction_id` in one Postgres transaction, retries a store that does not answer, and sets aside a message that can never be counted. A small replay tool. The idempotent producer on the sender. And, in a notebook, a Kafka transaction.

**The outcome:** every drill of this milestone ends with **counted twice 0**. The price is measured: with 30,000 messages waiting, one reader that counts once does **1,561** a second, and **1,910** without the check.

## The numbers

| Notebooks | Tests | Drills | Planted cases fixed | New words | Docker containers |
|---|---|---|---|---|---|
| 8 | 40 | 6 | 5 | 10 | 4 |

Cases 2, 4, 5, 6 and 7 are fixed here: the crash between the two writes, the payment sent twice, the reader that joins, the broken message, and the store that is down for twenty seconds.

[![The recap page of milestone 3. Click to open it](../../images/m3_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_recap.html)

## The pipeline diagram

**Where milestone 2 left it.**

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>"] --> T["Transport<br/><b>Kafka</b><br/>3 partitions, 2 brokers"]
    T --> R["Processor<br/><b>three readers</b><br/>❌ count, then commit every 50"]:::fault
    R --> S[("Store<br/><b>Postgres</b><br/>❌ cannot tell a repeat")]:::fault --> D["Dashboard<br/><b>Grafana</b>"]
    classDef fault fill:#f6e1dc,stroke:#a23b2a
```

**Where this milestone leaves it.** The first side strip, the dead-letter queue, is lit.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b><br/>idempotent producer"]:::changed --> T["Transport<br/><b>Kafka</b>"]
    T --> R["Processor<br/><b>three readers</b><br/>retry, set aside, count once"]:::changed
    R --> S[("Store<br/><b>Postgres</b><br/>+ the ids already counted")]:::changed --> D["Dashboard<br/><b>Grafana</b>"]
    R -. "a message that can never be counted" .-> Q["Dead-letter queue<br/><b>a second topic</b>"]:::changed
    Q -. "fixed by a person, sent again" .-> T
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## The three delivery guarantees, measured

The same crash drill, three ways. Only the order of the reader's two writes changes.

| Guarantee | The reader's order | Lost | Counted twice |
|---|---|---|---|
| At most once | Commit, then count | 3 | 1 (the payment sent twice) |
| At least once | Count, then commit (milestone 2) | 0 | 63 |
| Exactly once | Count with the id, in one store transaction | 0 | 0 |

Exactly once is an effect, not a delivery: the messages still arrive again, and each changes the store once.

## What changed, and what it cost

Milestone 2 next to milestone 3. Every number is on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html), with the command that measures it again.

| The question | Milestone 2 | Milestone 3 | |
|---|---|---|---|
| On a normal day, is anything counted twice? | 1 | 0 | better |
| A reader crashes 3 times: how many are counted twice? | 63 | 0 | better |
| A reader joins the group: how many are counted twice? | 13 | 0 | better |
| The store goes down: lost, counted twice? | 0, 91 | 0, 0 | better |
| One message cannot be read: how many are never counted? | 254 | 0 | better |
| How old is the number? (half within) | 0.68 s | 0.67 s | about the same |
| 30,000 messages wait: one reader counts | 1,789 a second | 1,561 a second | worse: the price |
| Lines of our own code | 319 | 472 | worse: the price |
| Things on call must check | 6 | 7 | worse: the price |
| Containers | 4 | 4 | the same |

## Run it

From the project folder, once: `uv sync` and `docker compose --profile m2 up -d`. Then from this milestone's folder:

```sh
uv run python -m marigold_pipeline play                                          # a quiet day: counted twice 0
uv run python -m marigold_pipeline play --drill crash-the-reader                 # three crashes: counted twice 0
uv run python -m marigold_pipeline play --drill crash-the-reader --guarantee at-least-once   # milestone 2's way: 63
uv run python -m marigold_pipeline play --drill crash-the-reader --guarantee at-most-once    # lost 3
uv run python -m marigold_pipeline play --drill a-reader-joins                   # a rebalance: counted twice 0
uv run python -m marigold_pipeline play --drill a-broken-message --replay-fixed  # set aside, fixed, counted once
uv run python -m marigold_pipeline replay --list                                 # what is in the dead-letter queue, and why
uv run python -m drills.stop_the_store --milestone 3                             # Postgres down for 20 s, on real time
uv run python -m scorecard measure --milestone 3                                 # the scorecard row, about fifteen minutes
```

## The lab

| Notebook | What you do | Words |
|---|---|---|
| `01_three_guarantees` | Crash the same reader three ways. Count what each way loses, and what it counts twice | Delivery guarantee, exactly once |
| `02_the_id_decides` | Remember every id counted, in the same store transaction. Watch a repeat change nothing | Idempotent consumer, dedup key |
| `03_try_again` | Stop the store while the reader counts. Wait, try again, wait longer, and know when to give up | Retry with backoff |
| `04_the_dead_letter_queue` | A message that can never be counted. Set it aside with its reason, and let the partition go on | Poison message, dead-letter queue |
| `05_putting_it_back` | Fix a set-aside message and send it again. Send it twice, and see it counted once | Replay |
| `06_the_idempotent_producer` | What the sender's own retry can double, the one setting that stops it, and what it costs | Idempotent producer |
| `07_a_kafka_transaction` | Read, add up and write as one. Abort it half way, and see what a reader is allowed to see | Kafka transaction |
| `08_the_production_version` | The same logic as a tested program. The drills. The scorecard. What is still wrong | |

## New words

| Word | Meaning |
|---|---|
| **Delivery guarantee** | What a crash costs: at most once loses, at least once counts again, exactly once does neither |
| **Idempotent consumer** | A reader for which the same message twice changes nothing |
| **Dedup key** | The field that says two messages are the same transaction. Here: transaction_id |
| **Retry with backoff** | Try again after a wait that grows each time, up to a cap, and give up after a limit |
| **Poison message** | A message that fails the same way every time. Trying again cannot help |
| **Dead-letter queue** | A second topic where a message that can never be counted is set aside, with its reason |
| **Replay** | Sending a fixed message back to the main topic, to be counted like any other |
| **Idempotent producer** | A sender whose own retries the broker keeps once, by a sender id and a number per message |
| **Kafka transaction** | Messages written and offsets committed together, or not at all. It covers Kafka only |
| **Exactly once** | An effect, not a delivery: a message may arrive again, and changes the store once |

Each word has an interview line in the project's [glossary](../../GLOSSARY.md).

## Run the tests

```sh
uv run pytest      # needs Kafka and Postgres; about five minutes, two drills run on real time
```

## What is still wrong

> The app team adds a field and renames another. Our reader breaks, or worse, reads empty values and carries on.

The reader checks that a message has its fields. It does not know which shape of message the app will send next week, or what a renamed field means. Milestone 4: a schema, and a registry that holds every version of it.
