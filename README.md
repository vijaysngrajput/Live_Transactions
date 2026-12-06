# Live Transactions: Event to Dashboard

**A hands-on streaming project.** Take one customer transaction from the moment it happens to a number on a live dashboard, and be able to say why that number is right.

> How much money moved in the last minute, how old is that number, and can I trust it?

The payments lead of a wallet app asks that at any moment of the day. You answer it seven times. Each time a part crashes, arrives late or arrives twice, and you count exactly what it cost.

**New here?** Start with [milestone 1's step-by-step guide](src/milestone_1_two_scripts/README.md#do-this-milestone-step-by-step).

## Watch it run, in your browser

**[▶ Open the live page of milestone 1](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html)**. Nothing to install.

It plays one real lunchtime of a wallet app through the pipeline. You see the business, then the two scripts running, then what happens when the reader is stopped, and when it crashes.

[![The flow page of milestone 1: the reader is stopped, and four messages wait in the file. Click to open the live page](images/m1_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html)

*Click the picture to open the page. It runs by itself. Use the six steps at the top to move through the story.*

| Live page | What you see |
|---|---|
| [**Milestone 1, running**](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html) | The business, two scripts on a quiet day, then each fault and its fix, on real transactions |
| [Milestone 1, the recap](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_recap.html) | What was built, the two faults drawn side by side, the scorecard, three questions |
| [**Milestone 2, running**](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html) | Kafka with three partitions and three readers. Then a payment counted before its top-up, a crash, and a broken message, each close up |
| [Milestone 2, the recap](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_recap.html) | The file and Kafka drawn side by side, what the key fixed, what a commit costs, the scorecard |
| [**Milestone 3, running**](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_flow.html) | Milestone 2 broken four ways: a restart, a payment sent twice, a store that goes down, a broken message. Then the reader that counts each transaction once, the proof, and the price |
| [Milestone 3, the recap](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_recap.html) | The three delivery guarantees measured, what counting once changed, and what it cost |
| [**Milestone 4, running**](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_flow.html) | The app team's releases played on milestone 3: a new field, a rename that loses a third of the day, and cents that are wrong with every check green. Then a schema, a registry and a contract |
| [Milestone 4, the recap](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_recap.html) | What the registry accepted and refused, the data contract, and what a schema cost |
| [**Milestone 5, running**](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_flow.html) | Milestone 4 broken three ways: a late payment in the wrong minute, one call to the store per transaction, a memory that only grows. Then one Spark job on event time, with a watermark, state and a checkpoint |
| [Milestone 5, the recap](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_recap.html) | The watermark after every five minutes, what it costs, and what Spark changed |
| [**Milestone 6, running**](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_flow.html) | Milestone 5 broken four ways: late payments dropped, a slow partition, a wrong clock, a number a batch old. Then one Flink job, one event at a time, a watermark per partition, keyed state and timers |
| [Milestone 6, the recap](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_recap.html) | Spark or Flink: when to choose which, measured on the same stream |
| [**Milestone 7, running**](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_flow.html) | Milestone 6's job, asked four things: serve new questions, be watched, take a sale day, be repaired after our own bug. Then the live system, its proof, its price, and the answer to the payments lead |
| [Milestone 7, the recap](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_recap.html) | The whole scorecard, seven milestones on one page |
| [The business](https://vijaysngrajput.github.io/Live_Transactions/understand_business/marigold_pay.html) | One payment, from the tap of a phone to the dashboard, and who is hurt by a wrong number |
| [The scorecard](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html) | Six factors, measured at the end of every milestone |

| | |
|---|---|
| **Who it is for** | You know Python and SQL, and you have used Docker once. You have never built a streaming pipeline. You do not need to know Kafka, Spark or Flink |
| **What you need** | Git, Python 3.12 or later, and [uv](https://docs.astral.sh/uv/). **Milestone 1 needs no Docker.** Milestones 2 to 7 need Docker with 8 GB of memory |
| **What it costs** | Nothing. No API key, no cloud account, no AI. Everything runs on your computer |
| **Status** | All seven milestones are complete |

It is the fourth project of the [D8Loop Data Engineering Projects](https://www.d8loop.com/modules/knowledge-corner/data-engineering-projects) series, in the **Streaming and real-time** category. The first three are [Retail Profit Stack](https://github.com/vijaysngrajput/retail-profit-stack), [Daily Orders: API to Warehouse](https://github.com/vijaysngrajput/daily-orders-api-to-warehouse) and [Quality Gates on a Running Pipeline](https://github.com/vijaysngrajput/quality-gates-on-a-running-pipeline).

## Try it in two minutes

You need Git and uv. **No Docker.**

```sh
git clone https://github.com/vijaysngrajput/Live_Transactions.git
cd Live_Transactions
uv sync                   # makes the virtual environment and installs everything
uv run python try_it.py   # 90 minutes of a wallet app, through two plain Python scripts
```

A sender writes each transaction to a file. A reader follows the file and adds up. The reader crashes three times.

```
Marigold Pay, a wallet app. Friday 27 November 2026, 11:30 to 13:00.
phones:  1,561 transactions sent. $17,672.97 paid in shops.

Two scripts and a file between them. A sender writes each transaction to the file.
A reader follows the file. For every transaction it does two things:
it counts it, and it saves its place. The reader crashed three times, between the two.

  the reader saves its place, then counts    lost 3 · counted twice 0 · wrong minute 5
  the reader counts, then saves its place    lost 0 · counted twice 3 · wrong minute 5

The same two lines, in the other order. Both dashboards are wrong.
Which line of the reader would you move to fix it?
```

That question is the project. **There is no such line.** Milestone 1 shows why, and the six after it build what does fix it.

Now play the same stream through the finished logic:

```sh
uv run python try_it.py --finished
```

```
The finished logic. The reader was stopped for ten seconds, and it crashed three times.
  reader started 5 times, crashed 3 times
  lost 0 · counted twice 0 · wrong minute 0

The dashboard equals the answer key: every minute, and every wallet.
```

## Or run it from a page, and stop the reader yourself

```sh
uv run python pipeline_live/server.py
```

The [live page](pipeline_live/) opens in your browser. It needs no Docker. The stream plays, the dashboard's number stands beside the answer key, and a button stops the reader.

![The live page: the stream playing, and a button that stops the reader](images/live.png)

## The idea

Most guides to streaming show one tool on a quiet day. They start Kafka, send ten messages, print them, and stop. Nothing crashes, nothing arrives late, nothing arrives twice. So you learn the commands, and you cannot answer the first follow-up question in an interview.

This project teaches it the other way round.

1. **Start with no tools.** You build the pipeline with two plain Python scripts. It works. Then you stop the reader halfway, and count the transactions that were lost and the ones that were counted twice.
2. **Every tool arrives as the answer to a fault.** Kafka is added because one file on one disk could not be shared or replayed. Retries and a dead-letter queue are added because one bad message stopped everything. Spark is added because adding up by arrival time gave wrong minutes. Flink is added because small batches were too slow for an alert. No tool is added because it is popular.
3. **One number tells the truth.** The stream of transactions is fixed and has an answer key. At the end of every milestone you compare the dashboard with the key: how many transactions were lost, how many were counted twice, how many landed in the wrong minute. Those three counts go down, milestone by milestone, to zero.
4. **The calculation stays simple, on purpose.** The pipeline adds up money per minute, keeps a balance, and raises one alert. Your hours go into the handling: order, retries, duplicates, late events, crashes, load.

## The business

**Marigold Pay** is a fictional wallet app. A customer adds money to their wallet, then pays in shops by tapping their phone. It is money moving, one event at a time, from phones. That gives it problems of its own: a phone with no signal that sends its payments four minutes late, an app that sends the same payment twice after a timeout, a phone with a wrong clock.

Three groups use the live numbers. Each is hurt in a different way when they are wrong.

| Who | What a wrong number does |
|---|---|
| The payments lead on call | They watch money per minute. A drop means shops cannot take payments. A number that is late or doubled sends them chasing a fault that is not there, or hides one that is |
| Customers | They see their wallet balance. A payment counted twice is money that seems to vanish |
| The risk team | They are told when one wallet spends a lot in a few minutes. An alert that comes a minute late is too late to stop the next payment |

Open [the business page](https://vijaysngrajput.github.io/Live_Transactions/understand_business/marigold_pay.html) to follow one payment from the tap to the dashboard.

[![The business page: one payment, from the tap to the dashboard. Click to open it](images/business.png)](https://vijaysngrajput.github.io/Live_Transactions/understand_business/marigold_pay.html)

## The pipeline diagram

Every milestone draws the same five boxes in the same places, so you see which box changed. This is the finished pipeline, as milestone 7 leaves it.

```mermaid
flowchart LR
    P["Phones<br/><b>generator</b>"] --> T["Transport<br/><b>Kafka</b>"] --> R["Processor<br/><b>Flink</b>"] --> S[("Store<br/><b>Postgres</b>")] --> D["Dashboard<br/><b>Grafana</b>"]
    R --> V[("Serving store<br/><b>ClickHouse</b>")]
    subgraph SIDE["Side strips"]
        direction LR
        Q["Dead-letter queue"] ~~~ G["Schema registry"] ~~~ C["State and checkpoints"] ~~~ M["Monitoring"]
    end
```

And the pipeline as it grows. One row is one milestone. A box in **bold** is the box that milestone changes.

| Milestone | Phones | Transport | Processor | Store | Dashboard | Side strip added |
|---|---|---|---|---|---|---|
| 1. Two scripts | generator | **a file** | **plain Python** | **SQLite** | **a printed table** | |
| 2. Kafka | generator | **Kafka** | plain Python, three readers | **Postgres** | **Grafana** | |
| 3. Counted once | generator | Kafka | **plain Python, idempotent** | Postgres | Grafana | Dead-letter queue |
| 4. Schemas | generator | **Kafka, with schemas** | plain Python | Postgres | Grafana | Schema registry |
| 5. Spark | generator | Kafka | **PySpark Structured Streaming** | Postgres | Grafana | State and checkpoints |
| 6. Flink | generator | Kafka | **Apache Flink** | Postgres | Grafana | |
| 7. Live | generator | Kafka | Flink, **and the spend alert** | Postgres, **and ClickHouse to serve** | Grafana, **and a health board** | **Monitoring, two alerts, a nightly batch total** |

## Milestones

Seven milestones. Each one opens with what is **still wrong** in the one before it, and closes with a measured scorecard.

| Milestone | What you do | Still wrong at the end | Status |
|---|---|---|---|
| [1. Two scripts, and what they lose](src/milestone_1_two_scripts/)<br/>[▶ live page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html) | Build the pipeline with two plain Python scripts. Stop the reader for ten seconds: 4 transactions are lost. Put a file between them: 0 are lost. Crash the reader between its two lines: 3 are counted twice, or 3 are lost | One file on one disk, one reader. A second team cannot read it. It cannot be made faster. If the disk dies, the events die | Done. 8 notebooks |
| [2. Kafka: one log, many readers](src/milestone_2_kafka/)<br/>[▶ live page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html) | Replace the file with Kafka: a topic, three partitions, two brokers. Give every message its wallet as a key. Three readers in one group, Postgres, and a Grafana board. With no key, 99 wallets are seen below zero. With the key, none | After any restart some transactions are counted twice. One broken message stops its partition for ever | Done. 8 notebooks |
| [3. Every transaction counted once](src/milestone_3_counted_once/)<br/>[▶ live page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_flow.html) | The three delivery guarantees, each one measured. Retries, a dead-letter queue, an idempotent reader, a transaction | The app team adds a field and renames another. Our reader breaks, or reads empty values and carries on | **Done** |
| [4. The message changes shape](src/milestone_4_schemas/)<br/>[▶ live page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_flow.html) | A schema and a schema registry. Which changes are safe. A contract between two teams | A phone that was offline lands its money in the wrong minute | **Done** |
| [5. Time, with PySpark Structured Streaming](src/milestone_5_spark/)<br/>[▶ live page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_flow.html) | Event time, windows, the watermark, state and checkpoints. One Spark job in place of three readers | A very late event is dropped in silence. A slow partition loses its late messages. The answer is a micro-batch old | **Done** |
| [6. The same job in Flink](src/milestone_6_flink/)<br/>[▶ live page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_flow.html) | One event at a time. A watermark per partition, late events kept, keyed state and timers, savepoints. Spark and Flink side by side | It has only run on one laptop, on a quiet day. Nobody is told when it falls behind | **Done** |
| [7. Run it live](src/milestone_7_live/)<br/>[▶ live page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_flow.html) | A serving store, ClickHouse, for questions that scan the raw events. Watch the job: a monitor, a health board, two alerts. A sale day with hot keys, partitions added while it runs, our own bug repaired by replaying the log, and a nightly batch total | Nothing, within this project. A warehouse and its models, and data quality gates on the batch side, belong to other projects: see *What this project is not* | **Done** |

You practise the five things this category is made of: **event streams, windows, late events, exactly-once output and state**.

After milestone 7, [the comparison page](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html) sets Kafka and Kinesis side by side: the same pipeline on a local Kinesis emulator, the same drills, the words, the limits and the bill. Its runnable folder is [kinesis_swap/](kinesis_swap/). The first test of that emulator is written up in [docs/spike_emulator.md](docs/spike_emulator.md).

## The scorecard

The same six factors are measured at the end of every milestone. A milestone is allowed to make a factor worse. When it does, the scorecard says so, and says why we pay it.

| Factor | The question it answers | Milestone 1: two scripts | Milestone 2: Kafka | Milestone 3: counted once | Milestone 4: schemas | Milestone 5: Spark | Milestone 6: Flink | Milestone 7: live |
|---|---|---|---|---|---|---|---|---|
| **Correct** | Does the dashboard equal the answer key? | lost 0, counted twice 0, wrong minute 5 | lost 0, counted twice **1**, wrong minute 5 | lost 0, counted twice **0**, wrong minute 5 | lost 0, counted twice 0. The rename refused; cents caught by the contract: 0 wrong cells | lost **4**, counted twice 0, wrong minute **0**. The four lost: two late payments dropped past the watermark, two set aside by the clock rule | lost **0**, counted twice 0, wrong minute 0. Late payments kept; a wrong clock with no rule: 0 lost; a quiet partition: 0 lost | lost 0, counted twice 0, wrong minute 0, in Postgres and in ClickHouse. The spend alert equals the key; the nightly batch total: lost 0, counted twice 0 |
| **Fresh** | How old is the number on the dashboard? | 0.59 seconds in the middle | 0.68 seconds in the middle | 0.67 seconds in the middle | 0.7 seconds in the middle | **2.48** seconds in the middle: a micro-batch every two seconds | **0.72** seconds in the middle: one event at a time | 0.74 seconds in the middle. A new question on 737,280 raw events: **2.44** ms in ClickHouse, 15.48 ms in Postgres |
| **Fast** | How many transactions per second before it falls behind? | Keeps up at 2,000 | Keeps up at 3,000, with three readers | Keeps up at 3,000. One reader with a backlog: 1,561 a second, where milestone 2 did 1,789 | Keeps up at 3,000. One reader with a backlog: 1,499 a second | Keeps up at 8,000, the fastest step. With a backlog: **9,571** a second | Keeps up at **250**, falls behind at 500. With a backlog: **221** a second: one write at a time | With a backlog: **143** a second, written to two stores. Sale day: lost 0, counted twice 0, at worst 84 seconds of the stream behind. Three partitions become six: 47 wallets moved, nothing lost |
| **Survives** | What happens when a part is stopped? | Stop the reader: lost 0. Three crashes: counted twice 3 | Stop a broker: lost 0. Three crashes: counted twice **63**. One broken message: 254 never counted | Three crashes: counted twice **0**. Store down 23 s: lost 0, twice 0. Broken message: set aside, 0 never counted | The same drills as milestone 3: counted twice **0** | Stopped and started from its checkpoint: counted twice 0. A crashed write: counted twice 0. A wrong clock with no rule: **926** lost | Savepoint and a new job: lost 0, counted twice 0. TaskManager killed: lost 0, counted twice 0. Store down: lost 0, counted twice 0 | Stopped twenty seconds: the alert **fired, then cleared**. TaskManager killed: lost 0, counted twice 0. Our own bug: wrong wallets 36, then 0 after the replay |
| **Cost** | What does it use? | 0 containers, 46 MB. In a cloud: about $3 a month, an estimate | 4 containers, **1,479 MB**. In a cloud: about $43 a month, an estimate | The same 4 containers, 1,504 MB. About $43 a month, an estimate | **5** containers, 1,880 MB. A message is 92 bytes in Avro, 223 in JSON | **6** containers, **3,433 MB**: Spark alone is 1,543 MB. About $86 a month, an estimate | **8** containers, 3,451 MB. About $135 a month, an estimate | **9** containers, **4,849 MB**. About $184 a month, an estimate |
| **Effort** | What must a person know and do to run it? | 4 moving parts, 228 lines, 3 things to check | 6 moving parts, 319 lines, 6 things to check | 6 moving parts, **472** lines, 7 things to check | 7 moving parts, **586** lines, 8 things to check | 8 moving parts, 632 lines, **11** things to check | 9 moving parts, **945** lines, **12** things to check | **11** moving parts, **1,382** lines, **15** things to check |

A milestone is allowed to make a factor worse, and milestone 2 does: it needs four containers, and a crash costs more, because the reader commits less often. That is what a log that survives a dead machine costs.

Measured on macOS, Apple silicon, from 2026-11-28 to 2026-11-30. Every row, with its note and the command that measures it, is on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html) and in [scorecard/scorecard.json](scorecard/scorecard.json).

## The planted cases

Sixteen faults are planted at known moments of the fixed stream, so each can be checked with a pencil.

| Case | What happens | First seen | Fixed in |
|---|---|---|---|
| The reader is stopped for ten seconds | 4 transactions are lost. A customer who added $50.00 sees -$49.91 | 1 | 1 |
| The reader crashes between writing and saving its place | 3 transactions are counted twice, or lost. One wallet shows -$4.96 where the key says $14.82 | 1 | 3 |
| A top-up and a payment for one wallet arrive in the wrong order | The balance goes to -$34.60. With no key, 99 of 120 wallets are seen below zero | 2 | 2 |
| The app sends one payment twice after a timeout | The same id is counted twice. One wallet is $15.95 short | 2 | 3 |
| One message is not valid | Its partition stops for ever: 254 transactions are never counted | 2 | 3 |
| A phone was offline for four minutes | Three payments land in the wrong minute | 4 | 5 |
| A phone was offline for forty minutes | Its two payments are later than the watermark, and dropped in silence | 5 | 6 |
| One partition gets nothing for ten minutes, then all at once | Spark's one watermark runs ahead: 48 of its 83 messages are dropped | 5 | 6 |
| A phone's clock is two hours ahead | The watermark jumps, and every honest event after it is "late": 926 lost with no clock rule | 5 | 6 |

All sixteen, with their moments and amounts, are in [answer_key/planted_cases.json](answer_key/planted_cases.json) and in the [data proposal](docs/source_data_proposal.md#3-the-planted-cases).

Four things **look wrong and are not**: a customer who really buys two coffees at the same shop, a minute with no payments at all, a real rise at lunchtime, and a wallet fifty cents under the alert limit. A pipeline must not remove, invent or alert on these.

## Start here

1. **Understand the business.** Open [the business page](https://vijaysngrajput.github.io/Live_Transactions/understand_business/marigold_pay.html).
2. **Try it in two minutes** (above).
3. **Work through the milestones in order**, starting with [milestone 1](src/milestone_1_two_scripts/).

The pages ending in `.html` are animated. GitHub shows only their source, so open them with these links. They are served by GitHub Pages, straight from this repository.

| Page | What it shows |
|---|---|
| [One payment, from the tap to the dashboard](https://vijaysngrajput.github.io/Live_Transactions/understand_business/marigold_pay.html) | The message, the five boxes, the three groups, and what a wrong number does to each |
| Flow pages: [1](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html) · [2](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html) · [3](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_flow.html) · [4](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_flow.html) · [5](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_flow.html) · [6](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_flow.html) · [7](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_flow.html) | The business, then the whole pipeline running on real transactions, then each fault and its fix. The same five boxes every time, so you see what changed |
| Recap pages: [1](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_recap.html) · [2](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_recap.html) · [3](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_3_counted_once/milestone_3_recap.html) · [4](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_recap.html) · [5](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_recap.html) · [6](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_recap.html) · [7](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_recap.html) | What was wrong, what you built, the scorecard, the words, three questions, what is still wrong |
| [The scorecard](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html) | All seven milestones in one table, growing as the project goes on |
| [The comparison page: Kafka and Kinesis](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html) | The same pipeline on a Kinesis emulator, the same drills on both, the words side by side, and the limits and prices from the AWS documentation |
| [The live page](pipeline_live/) | The stream playing, the dashboard beside the answer key, and a button that stops the reader. It needs a small local server, so it is not online |

No number on these pages is typed by hand. A script runs the real code and writes what happened into the page, and a test fails when a page is out of date.

| [![The recap page of milestone 1. Click to open it](images/m1_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_recap.html) | [![The scorecard. Click to open it](images/scorecard.png)](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html) |
|---|---|
| *The recap page of milestone 1. Click to open it.* | *The scorecard: six factors, measured. Click to open it.* |

[![The comparison page: the fixed stream going into three Kinesis shards, read by three readers that keep their place in a lease table. Click to open it](images/comparison.png)](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html)

## What you are given, and what you build

**Given, ready-made:**

| Folder | Holds |
|---|---|
| [generator/](generator/) | The transaction generator. It plays a fixed, seeded stream: the same events in the same order every time. At real speed, faster, or at a set number per second for load |
| [answer_key/](answer_key/) | The true count and total for every minute and category. The true final balance of every wallet. Every planted case |
| [compare/](compare/) | The compare script. It reads the dashboard's tables and the key, and prints three counts: lost, counted twice, wrong minute |
| [drills/](drills/) | One script per drill. Each stops or measures one part at a known moment |
| [scorecard/](scorecard/) | The scorecard: the file, the page, and the script that measures and builds them |

**Built by you, one milestone at a time:** everything between the generator and the dashboard.

## The words you learn

You meet the fault in Marigold Pay's own transactions first, and the word second. Milestone 1 teaches eleven: event, stream, batch and streaming, producer, consumer, long-running process, buffer, log, offset, at-least-once, at-most-once. Milestone 2 adds thirteen: broker, topic, partition, key, consumer group, rebalance, commit, lag, replication, acks, retention, compaction, batching.

Every word is in [GLOSSARY.md](GLOSSARY.md), with a line you can say in an interview. The theory behind each one is in the [D8Loop Data Pipeline knowledge base](https://www.d8loop.com/modules/knowledge-corner/data-pipeline). The project is the practice. The knowledge base is the theory.

## The interview spine

The opening question is almost always the same: *"Design a pipeline that takes transactions and shows them on a dashboard in real time."* The follow-ups decide the interview. Each one is answered by a milestone.

| The interviewer asks | Answered in |
|---|---|
| Your reader crashes halfway through. What happens to those transactions? | 1, 3 |
| How do you keep one customer's transactions in order? | 2 |
| The same transaction arrives twice. How does the total stay right? | 3 |
| One message is broken. Does everything stop? | 3 |
| The team upstream adds a field. What breaks? | 4 |
| An event arrives ten minutes late. Is it counted, and in which minute? | 5, 6 |
| Spark or Flink, and why? | 6 |
| How does the dashboard read the data? | 7 |
| How fresh is the dashboard, and how do you know when it falls behind? | 7 |
| Traffic is ten times higher on sale day. What do you change? | 7 |
| You shipped a bug yesterday. How do you fix yesterday's numbers? | 7 |
| Kafka or Kinesis, and why? | [The comparison page](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html) |

## How every milestone is built

The same standard as the three earlier projects, so if you know one project you know all four.

Each milestone is a **self-contained folder** under `src/`. It imports nothing from another milestone. Code is copied forward on purpose, so you can compare two folders.

```
src/<milestone>/
  README.md               what is still wrong, the two diagrams, the reading order, how to run it, the scorecard
  docs/                   BRD.md, HLD.md, LLD.md, each with the pipeline diagram
  notebooks/              the lab: numbered notebooks, run in order
  marigold_pipeline/      production code
  tests/                  tests for the production code
  milestone_N_flow.html   the whole pipeline at this milestone, animated
  milestone_N_recap.html  an animated closing page
```

Inside a milestone the work goes in this order: the three design documents, the lab notebooks, the production code and its tests, the drills, then the flow page and the recap page. **Every planted case has two tests.** A milestone is not done until its scorecard row is measured.

Shared by every milestone:

| Folder or file | Holds |
|---|---|
| [understand_business/](understand_business/) | The business page |
| [docs/source_data_proposal.md](docs/source_data_proposal.md) | The design of the event, the fixed stream, the planted cases and the answer key |
| `docker-compose.yml`, [dashboard/](dashboard/) | The containers, one profile per milestone, and the Grafana board with its panels already drawn |
| [docs/spike_emulator.md](docs/spike_emulator.md) | A test of the local emulator for Kinesis and S3, used from milestone 5 on, and by the comparison page |
| [kinesis_swap/](kinesis_swap/) | The comparison page, and the pipeline on Kinesis it is built from |
| `try_it.py` | The two-minute run |
| [pipeline_live/](pipeline_live/) | The live page |

## Set up

Milestone 1 needs only the first line. From milestone 2 on you need Docker: [milestone 2's README](src/milestone_2_kafka/#set-up) installs it click by click, for macOS, Windows and Linux, with a command after every step that proves it worked.

```sh
uv sync                             # the virtual environment. Nothing is installed outside the project
docker compose --profile m2 up -d   # from milestone 2: two Kafka brokers, Postgres and Grafana
docker compose --profile m4 up -d   # from milestone 4: the same, and the schema registry
docker compose --profile m5 up -d   # from milestone 5: the same, and an emulated S3 for Spark's checkpoints. Spark needs Java 17
docker compose --profile m6 up -d   # from milestone 6: the same without Spark, and a Flink cluster; its image is built the first time
docker compose --profile m7 up -d   # milestone 7: the same, and ClickHouse, the serving store
```

| Port | Used by |
|---|---|
| 8045 | The live page |
| 8046 | Milestone 1's direct link between the two scripts |
| 9192, 9193 | Kafka's two brokers |
| 5460 | The store: Postgres |
| 3050 | The board: Grafana, at http://localhost:3050 , no login |
| 8091 | The schema registry, from milestone 4 |
| 4566 | The object store: an emulated S3, from milestone 5. On the comparison page, also an emulated Kinesis and DynamoDB |
| 8081 | The Flink screen, from milestone 6 |
| 8124 | ClickHouse, the serving store of milestone 7 (HTTP) |

## Shut everything down

A reader and the live page run until you stop them: **Ctrl+C** in their terminal. The containers run until you stop them, from the project folder. Use the profile you started, `m2` to `m7`; here, milestone 2's:

```sh
docker compose --profile m2 down      # stops and removes the containers, and keeps the data
docker compose --profile m2 down -v   # the same, and deletes the topics and the tables
```

Everything milestone 1 makes is in the `data` folder. Delete it any time.

## Run the tests

Run each line on its own, from the project folder: each one `cd`s into its folder.

```sh
cd generator && uv run pytest                          # the fixed stream, the answer key, the business page
cd compare && uv run pytest                            # the compare script
cd scorecard && uv run pytest                          # the scorecard and its page
cd src/milestone_1_two_scripts && uv run pytest        # milestone 1: about twenty seconds
cd src/milestone_2_kafka && uv run pytest              # milestone 2: about four minutes. It needs the containers
cd src/milestone_3_counted_once && uv run pytest        # milestone 3: about five minutes. The same containers
cd src/milestone_4_schemas && uv run pytest            # milestone 4: about five minutes. The m4 containers
cd src/milestone_5_spark && uv run pytest              # milestone 5: about ten minutes. The m5 containers and Java 17
cd src/milestone_6_flink && uv run pytest              # milestone 6: about thirty-five minutes. The m6 containers
cd src/milestone_7_live && uv run pytest -m "not drill"  # milestone 7: about three minutes, one quiet day. The m7 containers; plain pytest adds every drill, about thirty-five minutes
cd kinesis_swap && uv run pytest                       # the comparison page: about fifteen seconds. The m5 containers; -m engines adds Spark and Flink
uv run pytest pipeline_live                            # the live page, from the project folder
```

Milestone 1's tests need nothing running. From milestone 2 on, the tests use the real containers of their milestone (and Java 17 for milestone 5), and are skipped with a clear line if they are not up.

## Built with

Python 3.12, [uv](https://docs.astral.sh/uv/), SQLite, pandas in the notebooks, psutil for one measurement, and pytest. That is all of milestone 1.

| From milestone 2 | Version | What runs |
|---|---|---|
| Apache Kafka | 4.4.0, with no ZooKeeper | The real software, in Docker. Two brokers |
| PostgreSQL | 18.7 | The real software, in Docker |
| Grafana | 13.3.2 | The real software, in Docker |
| confluent-kafka (the Python client) | 2.16 | In the project's virtual environment |
| psycopg | 3.3 | In the project's virtual environment |
| Confluent Schema Registry (from milestone 4) | 8.4.1 | The real software, in Docker. Free to run under the Confluent Community License |
| PySpark (from milestone 5) | 4.3.0, with Java 17 | The real software, on your computer: `local[3]`, three workers |
| Floci (from milestone 5) | 2.5.0 | **An emulator** of S3, in Docker, for Spark's and Flink's checkpoints. On the comparison page, also of Kinesis and DynamoDB. A copy of their interfaces, not the services |
| Apache Flink, with PyFlink (from milestone 6) | 2.3.0 | The real software, in Docker: a JobManager and a TaskManager, built from `docker/flink/Dockerfile` |
| ClickHouse (milestone 7) | 26.10.17.2 | The real software, in Docker. Apache 2.0 licence |

The object store is the only part that is emulated, and on the comparison page, Kinesis and DynamoDB.

## What this project is not

| Not here | Where it belongs |
|---|---|
| A clever calculation. The maths stays simple on purpose | |
| Fraud models, or any machine learning | |
| A cloud account, a real bill, or a deploy to a cloud | |
| Kubernetes | |
| Batch pipelines, dbt and Airflow | Daily Orders, and Quality Gates |
| A warehouse and its models | Daily Orders: API to Warehouse |
| Data quality gates on the batch side | Quality Gates on a Running Pipeline |
| AI | Retail Profit Stack |

## About the data

Everything here is fictional: Marigold Pay, its wallets, its merchants and every transaction. The stream is generated from a fixed seed, so everyone gets the same numbers. The project does not describe any real company's systems or data.

## Licence

[MIT](LICENSE). Use it, change it, and teach with it.
