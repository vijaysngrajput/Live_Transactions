# Milestone 6: The same job in Apache Flink

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete.

This folder is self-contained. Nothing in it imports from another milestone. **It needs Docker**: milestone 5's containers and a Flink cluster, whose image is built from [docker/flink/Dockerfile](../../docker/flink/Dockerfile) the first time it starts. Spark is not needed.

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_flow.html)**. Nothing to install. It plays a lunchtime on milestone 5's Spark job, breaks it four ways (a late payment dropped in silence, a slow partition that loses its data, a wrong clock, a number a batch old), then the Flink job, the proof, a payment that arrives before its top-up, a savepoint, and the price. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_recap.html), with **when to choose Spark, and when Flink**.

[![The flow page of milestone 6: partition 0 is quiet for ten minutes, and the messages it sends late are dropped. Click to open the live page](../../images/m6_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_flow.html)

## What was still wrong

Milestone 5 ended with this line:

> A payment later than the watermark is dropped, and nobody is told. A partition that falls behind loses its late messages. A phone with a wrong clock is set aside, not counted. And the answer is a micro-batch old.

## Why this milestone exists

Each problem below is a row of milestone 5's scorecard:

| The problem | Milestone 5, measured | What it asks for | The word | Milestone 6, measured |
|---|---|---|---|---|
| **Too late is dropped in silence** | lost 4 on a quiet day | Keep late events, correct their minute | **Allowed lateness, side output** | lost 0, 2 late kept |
| **A slow partition loses its data** | 51 dropped | A watermark per partition, and a rule for a quiet one | **Watermark per partition, idle partition** | lost 0 |
| **A wrong clock** | 926 lost with no rule; set aside with it | Keep it to its own partition, count it when it was sent | **Watermark per partition** | lost 0 with no rule; counted with it |
| **Every number waits for a batch** | 2.48 s in the middle | One event at a time | **One event at a time** | 0.72 s |

**What you build:** one PyFlink job on a real Flink cluster (a JobManager, and a TaskManager with three task slots). It reads the same Avro, fetching each schema from the registry by its id. It keeps a watermark per partition, keys every event by its wallet (repeats, the balance, and a hold for a payment that came before its top-up), keeps each minute's totals until the watermark is two hours past it, and sends late events and corrected clocks to a side output. A checkpoint every five seconds, and savepoints, in the object store.

## The numbers

| Notebooks | Tests | Drills | Planted cases fixed | New words | Docker containers |
|---|---|---|---|---|---|
| 6 | 21 | 7 | 3 | 11 | 8 |

Cases 11 (forty minutes late), 12 (a quiet partition) and 13 (a clock two hours ahead) are fixed here.

[![The recap page of milestone 6. Click to open it](../../images/m6_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_6_flink/milestone_6_recap.html)

## The pipeline diagram

**Where milestone 5 left it.**

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Spark job</b><br/>❌ late: dropped<br/>❌ one watermark per query<br/>❌ a batch old"]:::fault
    J --> S[("Store<br/><b>Postgres</b>")] --> D["Dashboard<br/><b>Grafana</b>"]
    classDef fault fill:#f6e1dc,stroke:#a23b2a
```

**Where this milestone leaves it.**

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Flink job</b><br/>one event at a time<br/>a watermark per partition<br/>keyed state, timers"]:::changed
    J --> S[("Store<br/><b>Postgres</b><br/>totals")] --> D["Dashboard<br/><b>Grafana</b>"]
    J -. "late events, corrected clocks" .-> L["Side output"]:::changed
    J -. "checkpoints, savepoints" .-> C["Object store, S3"]
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## Spark or Flink

Both ran the whole job, on the same stream, on the same laptop.

| Choose | When | Measured here |
|---|---|---|
| **Spark** | A number a few seconds old is fine; a backlog must be counted fast; the team knows DataFrames and SQL. | A backlog at 9,571 a second; 2.48 s old in the middle; 6 containers. |
| **Flink** | Fresh to the second; late and out-of-order events must be kept; per-key logic needs state and timers. | Lost 0 on a quiet day; 0.72 s old in the middle; a backlog at 221 a second; 8 containers. |

## What changed, and what it cost

Milestone 5 next to milestone 6. Every number is on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html), with the command that measures it again.

| The question | Milestone 5 | Milestone 6 | |
|---|---|---|---|
| On a quiet day, how many are lost? | 4 | 0 | better |
| One wrong clock, no clock rule: lost | 926 | 0 | better |
| A partition quiet for ten minutes: lost | 51 | 0 | better |
| Counted twice, on a quiet day? | 0 | 0 | the same |
| How old is the number? | half within 2.48 s | half within 0.72 s | better |
| 30,000 messages wait. How fast are they counted? | 9,571 a second | 221 a second | worse: the price |
| What does it run? | 6 containers, 3,433 MB | 8 containers, 3,451 MB | worse: the price |
| What must the person on call check? | 11 things | 12 things | worse: the price |
| How much code of our own? | 632 lines | 945 lines | worse: the price |

## Run it

From the project folder, once: `uv sync` and `docker compose --profile m6 up -d` (the first time, Docker builds the Flink image: a few minutes). Then from this milestone's folder:

```sh
uv run python -m marigold_pipeline play                                            # the whole stream through Flink, about three and a half minutes
uv run python -m marigold_pipeline play --trust-clock                              # no clock rule: one partition's watermark jumps
uv run python -m marigold_pipeline play --drill a-quiet-partition --no-idle        # the watermark waits for a quiet partition
uv run python -m marigold_pipeline play --drill a-payment-before-its-top-up --no-hold
uv run python -m marigold_pipeline play --drill stop-with-a-savepoint
uv run python -m marigold_pipeline play --drill kill-the-taskmanager
uv run python -m marigold_pipeline late                                            # the late events kept, the clocks corrected
uv run python -m scorecard measure --milestone 6                                   # the scorecard row, about an hour
```

The Flink screen is at `http://localhost:8081`: the job's graph, its checkpoints, its watermarks, and backpressure.

## The lab

| Notebook | What you do | Words |
|---|---|---|
| `01_one_event_at_a_time` | The cluster, its task slots, the job's graph, and how fresh a number is | One event at a time, task slot, parallelism |
| `02_a_watermark_per_partition` | One wrong clock moves one partition. A quiet partition, with idleness and without | Watermark per partition, idle partition |
| `03_late_events_kept` | Payments forty minutes late, added to their own minute and to a side output | Allowed lateness, side output |
| `04_keyed_state_and_timers` | A payment that arrives before its top-up waits for it | Keyed state, timer |
| `05_checkpoints_and_savepoints` | Stop with a savepoint, start again with fewer slots, and see backpressure | Savepoint, backpressure |
| `06_spark_or_flink` | The two scorecards side by side, the production version, and what is still wrong | |

## New words

| Word | Meaning |
|---|---|
| **One event at a time** | Each event goes through the job as it arrives, with no batch to wait for. A number is as old as the slowest step |
| **Keyed state** | State kept per key, such as per wallet, in the task that owns the key. Flink moves every event to the task of its key |
| **Timer** | A call-back a keyed function asks for: at a time on the computer's clock, or when the watermark passes a moment |
| **Watermark per partition** | Each source task keeps its own watermark. An operator that reads several takes the lowest, so one partition cannot move time for the others |
| **Idle partition** | A partition with nothing for a while. Flink stops waiting for it, so the watermark can move on |
| **Side output** | A second output of an operator, for records that need another road, such as late events |
| **Allowed lateness** | How long a minute's totals are kept after the watermark has passed the minute, so that a late payment can still be added to it. Two hours here; a payment later than that is recorded, and not counted |
| **Savepoint** | A checkpoint taken by hand, to stop a job and start a new version where the old one stopped |
| **Task slot** | A share of a TaskManager that runs one parallel copy of the job's operators |
| **Parallelism** | How many parallel copies of each operator run. Here three: one per partition |
| **Backpressure** | A slow operator makes the ones before it wait. Flink shows it on its screen, task by task |

Each word has an interview line in the project's [glossary](../../GLOSSARY.md).

## Run the tests

```sh
uv run pytest      # needs the m6 containers; about thirty-five minutes: each run plays the stream on the cluster
```

## What is still wrong

> It has only run on one laptop, on a quiet day and its drills. Nobody is told when it falls behind, and nobody has seen ten times the traffic or one merchant that takes most of it.

Milestone 7: run it live. A store many readers can ask at once, monitoring and alerts, ten times the load, a hot key, replay and backfill, and what it all costs.
