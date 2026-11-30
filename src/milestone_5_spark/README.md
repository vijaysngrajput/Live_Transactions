# Milestone 5: Time

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete.

This folder is self-contained. Nothing in it imports from another milestone. **It needs Docker** (milestone 4's containers and an emulated S3) **and Java 17**, for Spark.

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_flow.html)**. Nothing to install. It plays a lunchtime on milestone 4's pipeline, breaks it three ways (a late payment in the wrong minute, one call to the store per transaction, a memory that only grows), then the Spark job, the proof, what the watermark costs, and the price. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_recap.html).

**New here?** Follow [Do this milestone, step by step](#do-this-milestone-step-by-step): set up once, then the notebooks guide you.

[![The flow page of milestone 5: two phones were offline, and their payments land in the minute they arrive, not the minute they happened. Click to open the live page](../../images/m5_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_flow.html)

## What was still wrong

Milestone 4 ended with this line:

> We add up by the minute a message arrives, so a phone that was offline puts its money in the wrong minute. And every check is one call to Postgres per transaction.

## Why this milestone exists

Each problem below is a row of milestone 4's scorecard:

| The problem | Milestone 4, measured | What it asks for | The word | Milestone 5, measured |
|---|---|---|---|---|
| **A late payment lands in the wrong minute** | **5** payments in the wrong minute, on every run | The minute it happened, and how long to wait | **Event time**, **watermark** | Wrong minute **0** |
| **One call to the store per transaction** | With 30,000 waiting, one reader counts **1,499** a second (1,889 without the id check) | The ids in the job, a write per batch | **State**, **idempotent write** | The job counts **9,571** a second |
| **A memory that only grows, in two places** | Ids in a Postgres table, one row per transaction, for ever | State saved with the offsets, that forgets | **Checkpoint** | Stopped at 12:20 and started from the checkpoint: lost 4, counted twice **0** |

**What you build:** one Spark Structured Streaming job in place of the three readers. It reads milestone 4's Avro, holds each message against the contract and a new clock rule, counts by event time with a watermark of five minutes, drops a repeated id in its state, writes each changed row with its total once per batch, and saves its offsets and state to a checkpoint in an emulated S3.

## Do this milestone, step by step

> 1. Check your tools (2 minutes) · 2. Get the project ready (once) · 3. Start the containers (about a minute, longer the first time) · 4. Work through the eight notebooks · 5. Run the tests (about ten minutes) · 6. Open the pages · 7. Stop everything · 8. Next milestone

The notebooks are the guided part. These steps get you to notebook 01, and pick up again after notebook 08.

### Step 1. Check your tools

This milestone needs three tools: uv for Python, Docker for the containers, and Java 17, because Spark runs on Java. Check them before anything else, so nothing fails half way.

From any folder:

```sh
uv --version
docker --version
docker compose version
java -version
```

**Wait until:** each prints a version, in a second or two.
**You should see:**

```
uv 0.8.12 (36151df0e 2025-08-18)
Docker version 28.3.0, build 38b7060
Docker Compose version v2.38.1-desktop.1
openjdk version "17.0.17" 2025-10-21
...
```

**If it goes wrong:** `command not found` means the tool is not installed. uv: see the root README's [Set up](../../README.md#set-up). Docker: [milestone 2's Set up](../milestone_2_kafka/README.md#set-up) installs it click by click. Java: install Java 17 (on macOS, `brew install openjdk@17`). If `java -version` shows a version other than 17, Spark may not start.
**Next:** get the project ready, once.

### Step 2. Get the project ready, once

This makes the project's Python environment, with Spark and everything else this milestone imports. You do it once; later runs reuse it.

From the project folder:

```sh
uv sync
```

**Wait until:** the prompt comes back. When everything is already there, it takes well under a second; the first time, uv downloads the packages, which takes longer.
**You should see:**

```
Resolved 75 packages in 3ms
Audited 72 packages in 0.07ms
```

**If it goes wrong:** run it from the project folder (the one with `pyproject.toml`), not from this milestone's folder.
**Next:** start the containers the job reads from and writes to.

### Step 3. Start the containers

The Spark job runs on your computer, but it reads from Kafka, writes to Postgres and saves its checkpoint in an object store. Those run in containers. Start them before the notebooks: every notebook uses them.

From the project folder:

```sh
docker compose --profile m5 up -d
docker compose ps
```

**Wait until:** `docker compose ps` shows the containers `Up ... (healthy)`. The dashboard has no health check: `Up` is enough. The first time, Docker downloads the images, which can take several minutes; after that, about a minute.
**You should see** (`docker compose ps`, the name and status columns):

```
NAME                  ...   STATUS
marigold-dashboard    ...   Up 3 minutes
marigold-kafka-1      ...   Up 3 minutes (healthy)
marigold-kafka-2      ...   Up 3 minutes (healthy)
marigold-s3           ...   Up 3 minutes (healthy)
marigold-schemas      ...   Up 3 minutes (healthy)
marigold-store        ...   Up 3 minutes (healthy)
```

What each is for: `kafka-1` and `kafka-2` are the two Kafka brokers the phones send to. `schemas` is the schema registry that holds milestone 4's Avro contract. `store` is Postgres, where the totals go. `s3` is the object store, an emulated S3 where the job keeps its checkpoint. `dashboard` is Grafana, the board, at http://localhost:3050 (no login).
**If it goes wrong:** `port is already allocated` means something else uses that port: the root README's [Set up](../../README.md#set-up) lists every port. `Cannot connect to the Docker daemon` means Docker Desktop is not running: start it and try again.
**Next:** the notebooks. They take you through the rest.

### Step 4. Work through the notebooks, in order

The notebooks are the milestone. Each one builds one idea on the one before, so take them in order.

From this milestone's folder, `src/milestone_5_spark`:

```sh
uv run --with jupyterlab jupyter lab
```

This installs JupyterLab for this run only and opens your browser at the lab. The terminal keeps running: leave it open, and stop it with Ctrl+C when you finish the lab. Or, in VS Code: open a `.ipynb` file, choose "Select Kernel", and pick the project's `.venv`.

**Wait until:** the browser opens the lab. It was ready about 3 seconds after the command, with JupyterLab already in uv's cache; the first time, uv downloads it, which takes longer.
**You should see:**

```
[I 2026-11-30 21:00:39.973 ServerApp] http://localhost:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp]     http://127.0.0.1:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp] Use Control-C to stop this server and shut down all kernels (twice to skip confirmation).
```

Then open `notebooks/01_event_time.ipynb`, run the cells from top to bottom with Shift+Enter, read as you go, and go on to 02 when its last cell is done. Each notebook starts with "Where we are" and ends with "What you now know". Notebook 08 is the production version: it runs the whole milestone as one command, then its drills and its scorecard row.

All eight notebooks need the containers from step 3, and Java 17.

| Notebook | What you do | Words |
|---|---|---|
| `01_event_time` | When a payment happened, and when it reached us. Count by each, and see the payments that move | Event time, processing time |
| `02_windows` | Tumbling, sliding and session windows on the whole stream. Find the one true spend alert | Window |
| `03_the_watermark` | How long to wait. Four minutes late is counted; forty minutes late is dropped. Update and append | Watermark, late event, output mode |
| `04_one_wrong_clock` | A phone two hours ahead moves time for everyone. A partition that goes quiet loses its messages | |
| `05_state_and_the_checkpoint` | What the job remembers, where it keeps it, and how it starts again | State, checkpoint |
| `06_micro_batches` | Triggers, and a write that is safe to do twice. A crashed write, on the whole stream | Micro-batch, idempotent write |
| `07_a_join` | Each payment meets its shop: a stream joined to a table that does not change | Stream-to-table join |
| `08_the_production_version` | The same job as a tested program. The drills. The scorecard | |

**If it goes wrong:** if the browser does not open, copy the `http://localhost:8888/lab?token=...` line into it. If a cell fails with a connection error, or says Kafka or the object store does not answer, the containers are not up: go back to step 3.
**Next:** when notebook 08 is done, run the tests.

### Step 5. Run the tests

The tests check the same things the notebooks showed you, on the production code, so you know it still holds after a change.

From this milestone's folder, `src/milestone_5_spark`:

```sh
uv run pytest
```

**Wait until:** the last line. It takes about ten minutes: it runs the Spark job and its drills against the containers.
**You should see:**

```
25 passed
```

**If it goes wrong:** tests marked "skipped" did not run because the containers are down: go back to step 3, then run the tests again.
**Next:** open the pages and see the same story with the numbers you just made.

### Step 6. Open the pages

- [The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_flow.html): watch the three faults of milestone 4 happen, then the Spark job fix them, and what the watermark costs.
- [The recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_recap.html): the whole milestone on one page, to read again before an interview.

To measure the scorecard row again: `uv run python -m scorecard measure --milestone 5` from this milestone's folder, about twenty-five minutes (see [Every command, for later](#every-command-for-later)).
**Next:** stop what you started.

### Step 7. Stop everything

The lab and the containers keep running until you stop them.

Press Ctrl+C in the Jupyter terminal (twice to skip the question). Then, from the project folder:

```sh
docker compose --profile m5 stop   # stops the containers and keeps everything for next time
docker compose --profile m5 down   # or: removes the containers; the next run recreates what it needs
```

**Next:** the next milestone.

### Step 8. Next milestone

[Milestone 6](../milestone_6_flink/README.md): the same job in Apache Flink, because here a payment later than the watermark is dropped and nobody is told (see [What is still wrong](#what-is-still-wrong)).

## Every command, for later

From the project folder, once: `uv sync` and `docker compose --profile m5 up -d`. Java 17 must be installed. Then from this milestone's folder, `src/milestone_5_spark`:

```sh
uv run python -m marigold_pipeline play                            # the whole stream through the Spark job, about a minute
uv run python -m marigold_pipeline play --naive-clock              # no clock rule: one wrong clock moves the watermark
uv run python -m marigold_pipeline play --drill stop-the-job       # drill: stopped at 12:20, started from its checkpoint
uv run python -m marigold_pipeline play --drill crash-a-write      # drill: a write fails half way, the batch is written again
uv run python -m marigold_pipeline play --drill a-quiet-partition  # drill: one partition falls behind
uv run python -m marigold_pipeline run                             # the job on your computer's clock, until Ctrl+C; send with `send`
uv run python -m marigold_pipeline checkpoints                     # lists what the job keeps in the object store
uv run python -m scorecard measure --milestone 5                   # the scorecard row, about twenty-five minutes
uv run pytest                                                      # the 25 tests, about ten minutes
```

The object store is Floci, an emulated S3 on `http://localhost:4566`: MIT licence, no account and no token. It is a copy of S3's interface, not S3.

## The numbers

| Notebooks | Tests | Drills | Planted cases fixed | New words | Docker containers |
|---|---|---|---|---|---|
| 8 | 25 | 5 | 1 | 11 | 6 |

Case 10 (a phone four minutes offline) is fixed here. Cases 11, 12 and 13 are **seen** here, and measured: they are what the watermark costs, and milestone 6 fixes them.

[![The recap page of milestone 5. Click to open it](../../images/m5_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_5_spark/milestone_5_recap.html)

## The pipeline diagram

**Where milestone 4 left it.**

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro"] --> T["Transport<br/><b>Kafka</b>"]
    T --> R["Processor<br/><b>three readers</b><br/>❌ minute of arrival<br/>❌ one store call per transaction"]:::fault
    R --> S[("Store<br/><b>Postgres</b><br/>❌ a table of every id")]:::fault --> D["Dashboard<br/><b>Grafana</b>"]
    classDef fault fill:#f6e1dc,stroke:#a23b2a
```

**Where this milestone leaves it.** The third side strip, state and checkpoints, is lit.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Spark job</b><br/>event time, a watermark, state"]:::changed
    J --> S[("Store<br/><b>Postgres</b><br/>totals, once per batch")]:::changed --> D["Dashboard<br/><b>Grafana</b>"]
    J -. "offsets and state, every batch" .-> C["Checkpoint<br/><b>object store, S3</b>"]:::changed
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## What the watermark costs

Each Spark query keeps one watermark across all the partitions it reads: the latest event time it has seen, less five minutes. Measured on the same stream:

| What happened | The job |
|---|---|
| Two payments forty minutes late (planted case 11) | Dropped past the watermark, in silence |
| One phone's clock two hours ahead, with no clock rule (planted case 13) | The watermark jumped to 14:05. **926** transactions lost |
| The same, with the clock rule: an event cannot happen after it was sent | 2 set aside with the reason, the rest counted |
| Partition 0 gets nothing for ten minutes, then all of it (planted case 12) | **51** of 86 held messages dropped: the other partitions had moved the watermark on |

## What changed, and what it cost

Milestone 4 next to milestone 5. Every number is on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html), with the command that measures it again.

| The question | Milestone 4 | Milestone 5 | |
|---|---|---|---|
| How many payments are in the wrong minute? | 5 | 0 | better |
| On a quiet day, how many are lost? | 0 | 4 | worse: the price |
| Counted twice, on a quiet day? | 0 | 0 | the same |
| Calls to the store | one per transaction | one write per batch | better |
| Stop the processor, start it again: counted twice | 0 | 0 | the same |
| How old is the number? | half within 0.7 s | half within 2.48 s | worse: the price |
| 30,000 messages wait. How fast are they counted? | 2,844 a second | 9,571 a second | better |
| What does it run? | 5 containers, 1,880 MB | 6 containers, 3,433 MB | worse: the price |
| What must the person on call check? | 8 things | 11 things | worse: the price |
| How much code of our own? | 586 lines | 632 lines | worse: the price |

## New words

| Word | Meaning |
|---|---|
| **Event time** | When the event happened, by the clock of the phone that made it |
| **Processing time** | When the pipeline sees the event. Later than event time, and by a different amount each time |
| **Window** | A group of events by event time. Tumbling: fixed size, no overlap. Sliding: fixed size, overlapping. Session: closed by a gap |
| **Watermark** | The job's rule for how long to wait: the latest event time seen, less a delay. Five minutes here |
| **Late event** | An event older than the watermark when it arrives. Spark drops it |
| **State** | What a stream job remembers between batches: here, the ids it has seen and the sums so far |
| **Checkpoint** | The offsets a job will read, saved before each batch, and its state, saved after it, so that a new job can carry on |
| **Micro-batch** | Everything that arrived since the last trigger, read, counted and written together |
| **Output mode** | What a batch writes. Update: every row that changed. Append: a window once, when it is final |
| **Idempotent write** | A write that changes nothing when it is done twice. Here, each row is set to its total |
| **Stream-to-table join** | Adding what a table knows to every event of a stream, such as a shop's name to a payment |

Each word has an interview line in the project's [glossary](../../GLOSSARY.md).

## What is still wrong

> A payment later than the watermark is dropped, and nobody is told. A partition that falls behind loses its late messages. A phone with a wrong clock is set aside, not counted. And the answer is a micro-batch old.

Milestone 6: the same job in Apache Flink. One event at a time, a watermark per partition, late events kept and counted, and state with timers.
