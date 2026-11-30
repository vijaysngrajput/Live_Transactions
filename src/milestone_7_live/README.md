# Milestone 7: Run it live

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete. This is the last milestone.

This folder is self-contained. Nothing in it imports from another milestone. **It needs Docker**: milestone 6's containers, the Flink cluster among them, and ClickHouse.

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_flow.html)**. Nothing to install. It plays a lunchtime on milestone 6's Flink job, then asks four things of it: serve new questions, be watched, take a sale day, and be repaired after our own bug. Then the live system, its proof, the price, and the answer to the payments lead. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_recap.html), with **the whole scorecard**.

[![The flow page of milestone 7: on sale day one key takes nearly all of a minute's payments, and one copy does that work. Click to open the live page](../../images/m7_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_flow.html)

## What was still wrong

Milestone 6 ended with this line:

> It has only run on one laptop, on a quiet day and its drills. Nobody is told when it falls behind, and nobody has seen ten times the traffic or one merchant that takes most of it.

## Why this milestone exists

Each problem below is shown on the live job before its fix, then after it:

| The problem | Before the fix, measured | What it asks for | The word | After, measured |
|---|---|---|---|---|
| **A new question scans the raw events** | 15.48 ms on 737,280 raw events, Postgres | A serving store, built to scan | **Serving store, pre-added table** | 2.44 ms, ClickHouse; the board's table: 0.23 ms, Postgres |
| **Nobody is told when it falls behind** | no board, no alert | Watch, and alert with what to do | **Lag, freshness promise, alert** | the alert fired, then cleared |
| **Sale day** | never tried | Find the hot key; know what partitions do | **Hot key, skew, capacity** | lost 0, counted twice 0 |
| **Our own bug doubles refunds** | 36 wallets wrong | Repair with proof | **Replay, Lambda and Kappa** | 0 wrong after the replay, in 13.6 s |

**What you build:** the spend alert in the Flink job (a wallet's payments of the last five minutes of event time, in its keyed state); a serving store, ClickHouse, written by the same job; a monitor that samples lag, how far behind and how fresh every two seconds, a Grafana health board, and two alerts (more than a minute behind; the newest number more than ten seconds old) whose text says what fell behind and what to do; a nightly batch total with its own code; and four drills: the job stopped while the phones keep sending, a sale day, three partitions becoming six, and our own bug repaired by replaying the log.

## The answer to the payments lead

> How much money moved in the last minute, how old is that number, and can I trust it?

| | The answer, measured |
|---|---|
| How much money moved in the last minute? | $133.66 in 12:59, the newest minute, every category added up; ClickHouse says the same |
| How old is that number? | 0.74 s in the middle |
| Can I trust it? | lost 0, counted twice 0, wrong minute 0: equal to the answer key, in Postgres and in ClickHouse |

## The numbers

| Notebooks | Tests | Drills | Planted cases fixed | New words | Docker containers |
|---|---|---|---|---|---|
| 6 | 21 | 5 | 3 | 11 | 9 |

[![The recap page of milestone 7. Click to open it](../../images/m7_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_recap.html)

## The pipeline diagram

**Where milestone 6 left it.**

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Flink job</b>"]
    J --> S[("Store<br/><b>Postgres</b>")] --> D["Dashboard<br/><b>Grafana</b>"]
    N["❌ nobody watching<br/>❌ no spend alert<br/>❌ never a sale day"]:::fault
    classDef fault fill:#f6e1dc,stroke:#a23b2a
```

**Where this milestone leaves it.**

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Flink job</b><br/>+ the spend alert"]:::changed
    J --> S[("Store<br/><b>Postgres</b>")]
    J --> C[("Serving store<br/><b>ClickHouse</b>")]:::changed
    S --> D["Dashboard<br/><b>Grafana</b>"]
    M["Monitor<br/>lag, how far behind"]:::changed --> H["Health board<br/>and its alert"]:::changed
    T -. "the whole log, once a day" .-> B["Nightly batch total"]:::changed
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## The whole scorecard

Seven milestones, the same questions at the end of each. Every value, with its note and the command that measures it again, is on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html).

| The question | M1 | M2 | M3 | M4 | M5 | M6 | M7 |
|---|---|---|---|---|---|---|---|
| Lost (transactions) | 0 | 0 | 0 | 0 | 4 | 0 | 0 |
| Counted twice (transactions) | 0 | 1 | 0 | 0 | 0 | 0 | 0 |
| Wrong minute (transactions) | 5 | 5 | 5 | 5 | 0 | 0 | 0 |
| The middle value (seconds) | 0.59 | 0.68 | 0.67 | 0.7 | 2.48 | 0.72 | 0.74 |
| Containers (containers) | 0 | 4 | 4 | 5 | 6 | 8 | 9 |
| Memory (MB) | 46 | 1,479 | 1,504 | 1,880 | 3,433 | 3,451 | 4,849 |
| In a cloud, per month (US dollars) | ≈ 3.07 | ≈ 42.92 | ≈ 42.92 | ≈ 42.92 | ≈ 85.85 | ≈ 134.9 | ≈ 183.96 |
| Lines of our own code (lines) | 228 | 319 | 472 | 586 | 632 | 945 | 1,382 |
| Things on-call must check (checks) | 3 | 6 | 7 | 8 | 11 | 12 | 15 |

≈ an estimate, from published prices. Every other value was measured on this laptop.

## What changed, and what it cost

Milestone 6 next to milestone 7.

| The question | Milestone 6 | Milestone 7 | |
|---|---|---|---|
| On a quiet day, lost and counted twice | lost 0, twice 0 | lost 0, twice 0 | the same |
| Spend alerts against the answer key | not built | equal | better |
| A minute added up from the raw events | 15.48 ms, Postgres | 2.44 ms, ClickHouse | better |
| The board's read: the pre-added table | 0.23 ms, Postgres | 0.23 ms, Postgres | the same |
| Who is told when it falls behind? | nobody | the health board and its alert | better |
| How old is the number? | half within 0.72 s | half within 0.74 s | worse: the price |
| A backlog: how fast is it counted? | 221 a second | 143 a second | worse: the price |
| What does it run? | 8 containers, 3,451 MB | 9 containers, 4,849 MB | worse: the price |
| What must the person on call check? | 12 things | 15 things | worse: the price |
| How much code of our own? | 945 lines | 1382 lines | worse: the price |

## Run it

From the project folder, once: `uv sync` and `docker compose --profile m7 up -d`. Then from this milestone's folder:

```sh
uv run python -m marigold_pipeline play                                     # a quiet day: the spend alert, the serving store
uv run python -m marigold_pipeline play --drill the-job-falls-behind        # stopped twenty seconds: the alert fires, then clears
uv run python -m marigold_pipeline play --drill sale-day                    # ten times the traffic, one hot merchant
uv run python -m marigold_pipeline play --drill add-partitions              # three partitions become six while it runs
uv run python -m marigold_pipeline play --drill a-bug-that-doubles-refunds  # the bug, then the replay that repairs it
uv run python -m marigold_pipeline batch                                    # the nightly batch total, from the log
uv run python -m marigold_pipeline alerts                                   # the spend alerts, against the answer key
uv run python -m scorecard measure --milestone 7                            # the scorecard row, about an hour and a half
```

The boards are at `http://localhost:3050`: *money moving*, which reads Postgres, and *pipeline health*, with its two alerts. ClickHouse holds the same totals: `uv run python -m marigold_pipeline compare` holds both against the answer key. The Flink screen is at `http://localhost:8081`.

## The lab

| Notebook | What you do | Words |
|---|---|---|
| `01_serve` | The same question on raw events and on a pre-added table, in Postgres and in ClickHouse | Serving store, pre-added table |
| `02_watch` | A monitor, a health board, and the alert: the job stopped, then a sale day with one hot merchant | Lag, freshness promise, alert, hot key, skew, capacity |
| `03_more_partitions` | Three partitions become six while the stream runs: what happens to order | |
| `04_replay` | Our own bug doubles refunds. Fix it, replay the log, prove it, and check with a nightly batch | Replay, backfill, Lambda and Kappa |
| `05_the_spend_alert` | One wallet over the limit in five minutes, and one just under | |
| `06_the_whole_scorecard` | Seven milestones on one page, and the answer to the payments lead | |

## New words

| Word | Meaning |
|---|---|
| **Serving store** | A store built for reads that scan many rows, kept by the same job beside the store of record. Here, ClickHouse |
| **Pre-added table** | A small table the job keeps added up as events arrive, so a read never adds up the raw events |
| **Freshness promise** | How old the newest number on the board may be, said as a number, and watched. Here: under ten seconds, with an alert past it |
| **Lag** | How far the job is behind what has been sent: in messages, or in seconds of the stream |
| **Alert** | A message to a person when a number crosses its line, with what fell behind and what to do |
| **Hot key** | One key that takes most of the traffic, so one parallel copy does most of the work |
| **Skew** | Work spread unevenly between the parallel copies, because the keys are |
| **Replay** | Reading the log again from the start, through fixed code, to rebuild the results |
| **Backfill** | Running the pipeline over events from the past, to fill in results that were missing or wrong |
| **Lambda and Kappa** | Lambda: a fast stream and a slow batch path, side by side. Kappa: one stream path, replayed to repair |
| **Capacity** | How much the pipeline can take before it falls behind, measured, and what more of it would cost |

Each word has an interview line in the project's [glossary](../../GLOSSARY.md).

## Run the tests

```sh
uv run pytest      # needs the m7 containers; about forty minutes: each run plays the stream on the cluster
```

## What is still wrong

> Nothing, within this project. A warehouse and its models, and data quality gates on the batch side, belong to other projects, named in the README.

Next: [the comparison page](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html): the same pipeline on Kinesis, on a local emulator, side by side with Kafka. Its folder is [kinesis_swap/](../../kinesis_swap/).
