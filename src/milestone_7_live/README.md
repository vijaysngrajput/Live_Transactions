# Milestone 7: Run it live

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete. This is the last milestone.

This folder is self-contained. Nothing in it imports from another milestone. **It needs Docker**: milestone 6's containers, the Flink cluster among them, and ClickHouse.

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_flow.html)**. Nothing to install. It plays a lunchtime on milestone 6's Flink job, then asks four things of it: serve new questions, be watched, take a sale day, and be repaired after our own bug. Then the live system, its proof, the price, and the answer to the payments lead. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_recap.html), with **the whole scorecard**.

**New here?** Follow [Do this milestone, step by step](#do-this-milestone-step-by-step): set up once, then the notebooks guide you.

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

## Do this milestone, step by step

> 1. Check your tools (2 minutes) · 2. Get the project ready (once) · 3. Start the containers (about a minute; several the first time) · 4. Work through the six notebooks · 5. Run the tests (about two minutes) · 6. Open the pages · 7. Stop everything · 8. Next

The notebooks are the guided part. This section gets you to notebook 01, then picks up after notebook 06.

### Step 1. Check your tools

This milestone needs uv and Docker. Check them before anything else, so nothing fails halfway.

From any folder:

```sh
uv --version
docker --version
docker compose version
```

**Wait until:** each prints one line, at once.
**You should see:**

```
uv 0.8.12 (36151df0e 2025-08-18)
Docker version 28.3.0, build 38b7060
Docker Compose version v2.38.1-desktop.1
```

**If it goes wrong:** "command not found". Install uv with the root README's [Set up](../../README.md#set-up), and Docker with [milestone 2's install steps](../milestone_2_kafka/#set-up). Java is not needed here: only Spark, in milestone 5, needs it.
**Next:** get the project ready.

### Step 2. Get the project ready, once

This makes the project's virtual environment, with every library the code and the notebooks use. Nothing is installed outside the project.

From the project folder:

```sh
uv sync
```

**Wait until:** the prompt comes back. Here it took 0.02 seconds, because everything was already installed; the first time, uv downloads the libraries, which takes longer.
**You should see:**

```
Resolved 75 packages in 2ms
Audited 72 packages in 0.08ms
```

**If it goes wrong:** run it from the project folder, the one with `pyproject.toml`, not from this milestone's folder.
**Next:** start the containers the notebooks talk to.

### Step 3. Start the containers

Every notebook and every test reads from running containers: start them before you open a notebook.

From the project folder:

```sh
docker compose --profile m7 up -d
docker compose ps
```

**Wait until:** `docker compose ps` shows every container `Up`, and `(healthy)` where it has a health check (Grafana and the Flink worker have none: `Up` is enough). About a minute. The first time, Docker downloads the images and builds the Flink image, which can take several minutes.
**You should see:**

```
NAME                  STATUS
marigold-clickhouse   Up 3 minutes (healthy)
marigold-dashboard    Up 3 minutes
marigold-flink-jm     Up 3 minutes (healthy)
marigold-flink-tm     Up 3 minutes
marigold-kafka-1      Up 3 minutes (healthy)
marigold-kafka-2      Up 3 minutes (healthy)
marigold-s3           Up 3 minutes (healthy)
marigold-schemas      Up 3 minutes (healthy)
marigold-store        Up 3 minutes (healthy)
```

What each one is: `kafka-1` and `kafka-2` are the two Kafka brokers; `schemas` is the schema registry; `flink-jm` and `flink-tm` are the Flink cluster, its manager and its worker; `s3` is an emulated S3 for Flink's checkpoints; `store` is Postgres; `clickhouse` is the serving store; `dashboard` is Grafana, at http://localhost:3050 (no login).

**If it goes wrong:** "Cannot connect to the Docker daemon": open Docker Desktop and wait until it says it is running. A port already in use: the root README's [Set up](../../README.md#set-up) lists every port.
**Next:** open the notebooks.

### Step 4. Work through the six notebooks, in order

The notebooks teach this milestone one step at a time: each one measures a problem, fixes it, and measures it again.

From this milestone's folder, `src/milestone_7_live`:

```sh
uv run --with jupyterlab jupyter lab
```

This installs JupyterLab for this run only and opens your browser at the lab. The terminal keeps running: leave it open, and stop it with Ctrl+C when you finish the lab. Or, in VS Code: open a `.ipynb` file, choose "Select Kernel", and pick the project's `.venv`.

**Wait until:** the lines below appear. About 3 seconds when JupyterLab is already in uv's cache; the first time, uv downloads it, which takes longer.
**You should see:**

```
[I 2026-11-30 21:00:39.973 ServerApp] http://localhost:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp]     http://127.0.0.1:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp] Use Control-C to stop this server and shut down all kernels (twice to skip confirmation).
```

Then open `notebooks/01_serve.ipynb`, run the cells from top to bottom with Shift+Enter, and read as you go. When its last cell is done, go on to 02. Each notebook starts with "Where we are" and ends with "What you now know". Notebook 06 puts the whole scorecard of seven milestones on one page, and answers the payments lead. Every notebook needs the containers of step 3.

| Notebook | What you do | Words |
|---|---|---|
| `01_serve` | The same question on raw events and on a pre-added table, in Postgres and in ClickHouse | Serving store, pre-added table |
| `02_watch` | A monitor, a health board, and the alert: the job stopped, then a sale day with one hot merchant | Lag, freshness promise, alert, hot key, skew, capacity |
| `03_more_partitions` | Three partitions become six while the stream runs: what happens to order | |
| `04_replay` | Our own bug doubles refunds. Fix it, replay the log, prove it, and check with a nightly batch | Replay, backfill, Lambda and Kappa |
| `05_the_spend_alert` | One wallet over the limit in five minutes, and one just under | |
| `06_the_whole_scorecard` | Seven milestones on one page, and the answer to the payments lead | |

**If it goes wrong:** the browser does not open: copy the `http://localhost:8888/lab?token=...` line into it. A cell fails with a connection error: the containers are not up, go back to step 3.
**Next:** after notebook 06, run the tests.

### Step 5. Run the tests

The tests check the job's answers against the answer key on the live cluster, the same way the notebooks did. You already watched every drill in the notebooks, so you do not need to play them all again: two short runs are enough.

**5a. The checks that need nothing running.** From this milestone's folder, `src/milestone_7_live`:

```sh
uv run pytest -m needs_nothing
```

**Wait until:** the last line. Under a second.
**You should see:**

```
tests/test_flow_page.py ..                                               [ 25%]
tests/test_notebook_parity.py .                                          [ 37%]
tests/test_settings.py ..                                                [ 62%]
tests/test_words.py ...                                                  [100%]

======================= 8 passed, 13 deselected in 0.25s =======================
```

These hold the README, the pages, the glossary and the notebooks to each other: every notebook ran without an error, and every word means the same thing everywhere.

**5b. One quiet day through the live job.** From the same folder:

```sh
uv run pytest
```

**Wait until:** the last line. About two minutes: the 90-minute lunchtime is played once into the Flink job, at fifty times real speed, and every test here reads that one run. While it plays, each message is shown as it is sent, about fourteen a second: the time the phone sent it, the transaction, its kind, its amount and its merchant. The answer key's planted cases say what they are: a payment sent long after it happened, a phone whose clock is wrong, the same transaction sent twice.
**You should see:** 1,562 messages scroll by, then the tests' dots. Shortened here:

```
tests/test_batch.py .                                                    [  4%]
tests/test_flow_page.py

The quiet day: 11:30 to 13:00, sent at 50 times real speed, about two minutes.
  sent      transaction  kind       amount  merchant
  11:30:10  W038-0001    top_up     $50.00
  11:30:11  W032-0001    top_up     $40.00
  ...
  12:10:00  W102-0001    top_up     $50.00                    its clock says 14:10:00: 120 min ahead
  ...
  12:18:21  W031-0002    payment     $4.80  M06 cafe          happened 12:14:40: 4 min late
  ...
  12:33:20  W077-0002    payment    $31.00  M17 restaurant    happened 11:53:20: 40 min late
  ...
  12:59:49  W020-0004    top_up     $40.00
Sent 1562 messages, and waited for Flink's last totals. 119 s in all.

.......                                          [ 38%]
tests/test_notebook_parity.py .                                          [ 42%]
tests/test_pipeline.py ..sssss                                           [ 76%]
tests/test_settings.py ..                                                [ 85%]
tests/test_words.py ...                                                  [100%]

5 drills not played: a drill plays the whole stream again: uv run pytest --drills plays every drill, about thirty-five minutes
================== 16 passed, 5 skipped in 120.19s (0:02:00) ===================
```

The two dots of `test_pipeline.py` are the proof: Postgres and ClickHouse both equal the answer key, and the spend alert is raised for W058 only. Its five `s` are the drills, not played. `test_batch.py` adds the whole log up again with the nightly batch's own code.

**5c. Only if you change the job's code: every drill again.** The five drill tests play the stream again, once each, with its drill: sale day, more partitions, the refund bug and its replay, the job stopped, the TaskManager killed. Notebooks 02 to 04 already ran them in front of you, so you do not need this to finish the milestone. Run it when you change `job.py`, before you trust the change:

```sh
uv run pytest --drills                    # all 21 tests: about thirty-five minutes
uv run pytest --drills -k refund_bug      # or one drill, after the quiet day: a few minutes
```

**If it goes wrong:** every test says "skipped": the containers are down. Its one line says what to type: from the project folder, `docker compose --profile m7 up -d`, then run the tests again.
**Next:** open the pages.

### Step 6. Open the pages

The pages show what you just built, without running anything.

- [The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_flow.html): watch the four asks in order, and on sale day, see one key take nearly all of a minute's payments.
- [The recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_7_live/milestone_7_recap.html): the whole scorecard, and what each milestone cost.

To measure this milestone's scorecard row again: `uv run python -m scorecard measure --milestone 7`, from this milestone's folder. About an hour and a half.

**Next:** stop everything.

### Step 7. Stop everything

The containers use about 4.8 GB of memory while they run.

Stop JupyterLab with Ctrl+C in its terminal (twice to skip the question). Then, from the project folder:

```sh
docker compose --profile m7 stop   # stops the containers, keeps everything for next time
docker compose --profile m7 down   # or: removes the containers; the next up recreates what it needs
```

**Next:** the last step.

### Step 8. Next

This is the last milestone. Next: [the comparison page](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html), the same pipeline on Kinesis, side by side with Kafka. Its folder is [kinesis_swap/](../../kinesis_swap/).

## Every command, for later

From the project folder, once:

```sh
uv sync                             # the virtual environment; seconds once installed
docker compose --profile m7 up -d   # the m7 containers; about a minute, several the first time
```

Then from this milestone's folder, `src/milestone_7_live`:

```sh
uv run --with jupyterlab jupyter lab                                        # the lab; runs until Ctrl+C
uv run python -m marigold_pipeline play                                     # a quiet day: the spend alert, the serving store
uv run python -m marigold_pipeline play --drill the-job-falls-behind        # stopped twenty seconds: the alert fires, then clears
uv run python -m marigold_pipeline play --drill sale-day                    # ten times the traffic, one hot merchant
uv run python -m marigold_pipeline play --drill add-partitions              # three partitions become six while it runs
uv run python -m marigold_pipeline play --drill a-bug-that-doubles-refunds  # the bug, then the replay that repairs it
uv run python -m marigold_pipeline batch                                    # the nightly batch total, from the log
uv run python -m marigold_pipeline alerts                                   # the spend alerts, against the answer key
uv run python -m marigold_pipeline compare                                  # Postgres and ClickHouse, against the answer key
uv run pytest -m needs_nothing                                              # the checks that need no container; under a second
uv run pytest                                                               # one quiet day through the live job; about two minutes, each message shown
uv run pytest --drills                                                      # every drill too, after a change to the job; about thirty-five minutes
uv run python -m scorecard measure --milestone 7                            # the scorecard row, about an hour and a half
```

The boards are at `http://localhost:3050`: *money moving*, which reads Postgres, and *pipeline health*, with its two alerts. ClickHouse holds the same totals: `compare` holds both against the answer key. The Flink screen is at `http://localhost:8081`.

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

## What is still wrong

> Nothing, within this project. A warehouse and its models, and data quality gates on the batch side, belong to other projects, named in the README.

Next: [the comparison page](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html): the same pipeline on Kinesis, on a local emulator, side by side with Kafka. Its folder is [kinesis_swap/](../../kinesis_swap/).
