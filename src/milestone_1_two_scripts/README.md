# Milestone 1: Two scripts, and what they lose

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete.

This folder is self-contained. Nothing in it imports from another milestone. **It needs no Docker.**

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html)**. Nothing to install. It shows the business, then the two scripts running, then each fault and its fix. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_recap.html).

**New here?** Follow [Do this milestone, step by step](#do-this-milestone-step-by-step): set up once, then the notebooks guide you.

[![The flow page of milestone 1: the reader is stopped, and four messages wait in the file. Click to open the live page](../../images/m1_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html)

## Why this milestone exists

Marigold Pay is a fictional wallet app. A customer adds money to their wallet, then pays in shops by tapping their phone. Every tap is one message from the phone.

One person is on call for payments. At any moment they ask: *how much money moved in the last minute, how old is that number, and can I trust it?* Today there is nothing between the phones and that number.

There is no earlier milestone, so nothing is "still wrong" yet. This milestone makes the first fault itself. It builds the simplest pipeline that works, and then stops a part of it.

**What you build:** two plain Python scripts. A sender plays the phones. A reader adds up each transaction as it arrives, and writes two small tables. Then you stop the reader for ten seconds. Then you repair it with a file between the two scripts, and a reader that remembers its place.

**The outcome:** with nothing between the two scripts, ten seconds without a reader lose **4** transactions, and a customer who added $50.00 sees **-$49.91**. With a file between them, the same ten seconds lose **0**. But the reader now does two things for every transaction, and a crash between the two costs something in either order: **3** transactions counted twice, or **3** lost. You have invented the log, the offset, at-least-once and at-most-once, with no tool.

## Do this milestone, step by step

> 1. Check your tools (2 minutes) · 2. Get the project ready (once) · 3. No containers in this milestone · 4. Work through the eight notebooks · 5. Run the tests · 6. Open the pages · 7. Stop everything · 8. Next milestone

The notebooks are the guided part. These steps get you to notebook 01, and pick up again after notebook 08.

### Step 1. Check your tools

This milestone needs only uv, so check it before anything else.

From any folder:

```sh
uv --version
```

**Wait until:** it prints at once.
**You should see:**

```
uv 0.8.12 (36151df0e 2025-08-18)
```

Your version number can be newer.
**If it goes wrong:** `uv: command not found` means uv is not installed, or the terminal is older than the install. See [Set up](#set-up) to install it, and [If something goes wrong](#1-uv-command-not-found). Docker (from milestone 2) and Java 17 (from milestone 5) are not needed yet: the root README's [Set up](../../README.md#set-up) and [milestone 2's Set up](../milestone_2_kafka/README.md#set-up) install them when you get there.
**Next:** get the project's packages.

### Step 2. Get the project ready, once

The notebooks, the tests and the commands all run in the project's own virtual environment, so make it first.

From the project folder, `Live_Transactions`:

```sh
uv sync
```

**Wait until:** it returns. The first time it installs about 150 MB into `.venv`: about a minute. After that it takes well under a second.
**You should see**, on a run after the first:

```
Resolved 75 packages in 3ms
Audited 72 packages in 0.08ms
```

**If it goes wrong:** if you are not in the project folder, uv cannot find the project. `cd` into `Live_Transactions` and run it again.
**Next:** step 4. Step 3 is for the milestones that use Docker.

### Step 3. No containers in this milestone

This milestone needs no Docker: the two scripts, the file and the SQLite store all run as plain Python on your computer. Docker arrives in milestone 2, with Kafka. Go straight to step 4.

### Step 4. Work through the notebooks, in order

The notebooks are the lab: they build the two scripts with you, stop the reader, and repair it, one idea at a time.

From this milestone's folder, `src/milestone_1_two_scripts`:

```sh
uv run --with jupyterlab jupyter lab
```

It installs JupyterLab for this run only, and opens your browser at the lab. The terminal keeps running: leave it open, and stop it with Ctrl+C when you finish the lab. Or, in VS Code: open a `.ipynb` file, choose **Select Kernel**, and pick the project's `.venv`.

**Wait until:** the browser opens the lab. It was ready about 3 seconds after the command, with JupyterLab already in uv's cache. The first time, uv downloads JupyterLab, which takes longer.
**You should see:**

```
[I 2026-11-30 21:00:39.973 ServerApp] http://localhost:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp]     http://127.0.0.1:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp] Use Control-C to stop this server and shut down all kernels (twice to skip confirmation).
```

**If it goes wrong:** if the browser does not open, copy the `http://localhost:8888/lab?token=...` line into it.

Then open `notebooks/01_one_payment_one_event.ipynb`. Run the cells from top to bottom with Shift+Enter, and read as you go. When its last cell is done, go on to `02`. Each notebook starts with "Where we are" and ends with "What you now know". Each takes about ten minutes. No notebook needs a second terminal or any container: it starts what it needs, and stops it.

Notebook 08 is the production version: it runs the whole milestone as one command, with its drills and its scorecard row.

| Notebook | What you do | New words |
|---|---|---|
| `01_one_payment_one_event` | Meet Marigold Pay and the question. Read one message. See why the stream has no end | Event, stream |
| `02_add_it_up_at_the_end` | Work the numbers out by hand, after the last event. See how old that answer is | Batch and streaming |
| `03_two_scripts` | Count each event as it arrives. Hold the dashboard against the answer key | Producer, consumer |
| `04_stop_the_reader` | Run the reader as a real program. Stop it for ten seconds, and count what is lost | Long-running process |
| `05_a_file_between_them` | Write every event to a file first. Stop the reader again, and lose nothing | Buffer, log |
| `06_remember_the_place` | Restart a reader that forgot where it was. Then give it a saved place | Offset |
| `07_the_crash_between_two_lines` | Crash the reader between its two lines, in both orders | At-least-once, at-most-once |
| `08_the_production_version` | The same logic as a tested program. The scorecard. What is still wrong | |

Notebooks 2 and 7 save what you worked out by hand in `notebooks/results/`. A test holds the production code against it, so run the notebooks in order the first time.

**Next:** when notebook 08 is done, run the tests.

### Step 5. Run the tests

The tests hold the production code of notebook 08 against what the lab showed.

From this milestone's folder, `src/milestone_1_two_scripts`:

```sh
uv run pytest
```

**Wait until:** about twenty seconds. The tests use their own folders, never yours.
**You should see**, as the last line:

```
65 passed
```

**If it goes wrong:** a test marked "skipped" says "Run notebook 2 first" or "Run notebook 7 first": those two tests need the results the notebooks save. Run those notebooks, then the tests again.
**Next:** open the pages.

**Every planted case has two tests:** one where the fault is played and the number is wrong, and one that proves what this milestone claims about it. For case 1: with the file, nothing is lost. For case 2: moving the line does not fix it.

Three tests use two real programs and a real crash between the two lines.

### Step 6. Open the pages

The pages show what you just built, with the real numbers of this milestone.

- [The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html): watch the reader stop for ten seconds, and the 4 lost transactions, then the file that loses 0.
- [The recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_recap.html): the scorecard row, and three questions to check yourself.

To measure the scorecard row again on your own computer, see [The scorecard](#the-scorecard): about six minutes.

**Next:** stop what is running.

### Step 7. Stop everything

Press Ctrl+C in the JupyterLab terminal (twice to skip the question). There are no containers to stop. If you started a reader from a terminal, press Ctrl+C in its terminal too. See [Shut it down](#shut-it-down) for the rest.

**Next:** the next milestone.

### Step 8. Next

[Milestone 2](../milestone_2_kafka/README.md) replaces the file with Kafka: one log that a second team can read, and that does not die with one disk. See [Still wrong](#still-wrong).

## Every command, for later

All of these run from this milestone's folder, `src/milestone_1_two_scripts`. `play` runs the whole day on the stream's own clock: about a second, and the same numbers every time.

```sh
uv run python -m marigold_pipeline play --pipeline direct                           # a quiet day: about a second
uv run python -m marigold_pipeline play --pipeline direct --drill stop-the-reader   # stop the reader, nothing between the scripts: lost 4, about a second
uv run python -m marigold_pipeline play --pipeline file --drill stop-the-reader     # the same, with the file: lost 0, about a second
```

The last one prints:

```
pipeline: sender -> file -> reader, place saved after counting
drill:    The reader is stopped for ten seconds, from 12:20:00 to 12:20:10

  sent by the phones            1561
  counted by the reader         1561
  reader started                   2   crashed 0

compare: the dashboard against the answer key

  lost               0   transactions the dashboard never counted
  counted twice      0   transactions counted more than once
  wrong minute       5   payments counted in a minute that is not their own
```

**Wrong minute is 5 on every run of this milestone.** Two phones had no signal, and the reader uses the minute a message reached us. Milestone 5 explains and fixes it.

The same code as two real, long-running programs, on your computer's clock. Use two terminals:

```sh
uv run python -m marigold_pipeline read --from file            # terminal 1: runs until Ctrl+C
uv run python -m marigold_pipeline send --to file --speed 60   # terminal 2: one minute of the stream each second, so the 90 minutes take about a minute and a half
```

And three commands that only look:

```sh
uv run python -m marigold_pipeline dashboard --minute 12:20   # only looks: the tables, and how far behind the reader is
uv run python -m marigold_pipeline compare                    # only looks: lost, counted twice, wrong minute
uv run python -m marigold_pipeline reset                      # deletes what the runs made, to start from nothing
```

## The numbers

| Notebooks | Tests | Drills | Planted cases seen | Planted cases fixed | New words | Docker containers |
|---|---|---|---|---|---|---|
| 8 | 65 | 4 | 2 | 1 | 11 | 0 |

Case 1, the stopped reader, is fixed here. Case 2, the crash between two lines, is seen here and fixed in milestone 3.

## The pipeline diagram

Every milestone draws the same five boxes in the same places: **Phones → Transport → Processor → Store → Dashboard**. Only what is inside a box changes. Four side strips are lit when a later milestone adds them.

**Where this milestone starts.** Two scripts, with nothing between them. The fault is marked on the box where it happens.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>"] --> T["Transport<br/><b>nothing</b><br/>❌ a message sent while<br/>the reader is down is gone"]:::fault
    T --> R["Processor<br/><b>reader</b>"] --> S[("Store<br/><b>SQLite</b>")] --> D["Dashboard<br/><b>a printed table</b>"]
    subgraph SIDE["Side strips: none yet"]
        direction LR
        Q["Dead-letter queue"]:::notyet ~~~ G["Schema registry"]:::notyet ~~~ C["State and checkpoints"]:::notyet ~~~ M["Monitoring"]:::notyet
    end
    classDef fault fill:#f6e1dc,stroke:#a23b2a,stroke-width:2px,color:#1d2327
    classDef changed fill:#dcefe9,stroke:#0f6b5c,stroke-width:2px,color:#1d2327
    classDef notyet fill:none,stroke:#9aa4ab,stroke-dasharray:4 3
```

**Where this milestone ends.** A file between them. The changed boxes are highlighted.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>"] --> T["Transport<br/><b>a file: events.log</b><br/>✅ keeps every message"]:::changed
    T --> R["Processor<br/><b>reader</b><br/>remembers its place"]:::changed --> S[("Store<br/><b>SQLite</b>")] --> D["Dashboard<br/><b>a printed table</b>"]
    subgraph SIDE["Side strips: none yet"]
        direction LR
        Q["Dead-letter queue"]:::notyet ~~~ G["Schema registry"]:::notyet ~~~ C["State and checkpoints"]:::notyet ~~~ M["Monitoring"]:::notyet
    end
    classDef fault fill:#f6e1dc,stroke:#a23b2a,stroke-width:2px,color:#1d2327
    classDef changed fill:#dcefe9,stroke:#0f6b5c,stroke-width:2px,color:#1d2327
    classDef notyet fill:none,stroke:#9aa4ab,stroke-dasharray:4 3
```

The dashboard in this milestone is a printed table, the compare script, and the [live page](../../pipeline_live/). The Grafana board arrives with Docker, in milestone 2.

## Read it in this order

1. **[The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html)**: open it in a browser first. It shows the business, then the pipeline running, then each fault and its fix.
2. [docs/BRD.md](docs/BRD.md): what the business needs and why.
3. [docs/HLD.md](docs/HLD.md): the two scripts, the file, and the two lines of the reader.
4. [docs/LLD.md](docs/LLD.md): the message, the tables, the commands, the drills. Keep it open for the next two steps.
5. The notebooks in `notebooks/`, from `01` to `08`.
6. The code in `marigold_pipeline/` and `tests/`.
7. **[The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_flow.html)** again, to check what you learned.
8. [The recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_recap.html): a look back, the scorecard, and three questions.

On GitHub these links open the live pages. In your own copy of the project, the files are `milestone_1_flow.html` and `milestone_1_recap.html` in this folder: open them in a browser.

## What is in this folder

| Folder or file | Holds |
|---|---|
| [docs/](docs/) | [BRD](docs/BRD.md), [HLD](docs/HLD.md) and [LLD](docs/LLD.md), each with the pipeline diagram |
| `notebooks/` | The lab: eight notebooks, run in order, plus `lab_helpers.py` |
| `marigold_pipeline/` | The production code: `store`, `log_file`, `reader`, `direct`, `scripts`, `pipeline` |
| `tests/` | Tests for the production code |
| `milestone_1_flow.html` | The whole pipeline at this milestone, running, with real transactions: the business, the pipeline on a quiet day, then each fault |
| `milestone_1_recap.html` | The closing page |

Given, and shared by every milestone, in the project folder: [generator/](../../generator/), [answer_key/](../../answer_key/), [compare/](../../compare/), [drills/](../../drills/), [scorecard/](../../scorecard/).

## Set up

This milestone needs Git, Python 3.12 or later, and [uv](https://docs.astral.sh/uv/). Nothing else. After every step there is one command that proves the step worked.

**Tested on:** macOS on Apple silicon. The Windows and Linux steps follow uv's own instructions, and I have not run them on a clean machine. If a screen looks different, trust the screen.

| Thing | Size | Time |
|---|---|---|
| Git and uv | Small | A few minutes |
| Python 3.12 | uv downloads it for you if you do not have it | A minute |
| The project's packages | About 150 MB in `.venv` | A minute |
| Memory | About 50 MB while it runs | |

### Step 1: Install uv

| System | Command |
|---|---|
| macOS, Linux | `curl -LsSf https://astral.sh/uv/install.sh \| sh` |
| Windows (PowerShell) | `powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 \| iex"` |

Close the terminal and open a new one.

**Prove it:**

```sh
uv --version
```

It prints a version number, such as `uv 0.8.12`.

### Step 2: Get the project and its packages

```sh
git clone https://github.com/vijaysngrajput/Live_Transactions.git
cd Live_Transactions
uv sync
```

`uv sync` makes a virtual environment in `.venv` and installs everything into it. Nothing is installed outside the project.

**Prove it:**

```sh
uv run python try_it.py
```

It ends with the line `Which line of the reader would you move to fix it?`

### Step 3: Open the notebooks

In VS Code, install the **Python** and **Jupyter** extensions. Open a notebook from `notebooks/`, choose **Select Kernel**, then **Python Environments**, and pick this project's `.venv`.

**Prove it:** run the first cell of `01_one_payment_one_event`. It prints `1561 messages, from 11:30 to 13:00 on Friday 27 November 2026.`

## If something goes wrong

### 1. `uv: command not found`

On Windows: `uv : The term 'uv' is not recognized`.

**Fix:** close the terminal and open a new one. The installer changes your path, and an open terminal does not see the change.

### 2. `No module named marigold_pipeline`

```
/.venv/bin/python: No module named marigold_pipeline
```

**Fix:** the `marigold_pipeline` commands are run from this milestone's folder: `cd src/milestone_1_two_scripts`. The `drills`, `compare`, `generator` and `scorecard` commands work from any folder of the project.

### 3. A port is already in use

```
OSError: [Errno 48] Address already in use
```

On Windows the message is `[WinError 10048]`. On Linux it is `[Errno 98]`. Another program uses port 8046, or an older reader of yours is still running.

**Fix:** stop the older reader with Ctrl+C in its terminal. Or use another port for both programs:

| System | Command |
|---|---|
| macOS, Linux | `MARIGOLD_PORT=8056 uv run python -m marigold_pipeline read --from direct` |
| Windows (PowerShell) | `$env:MARIGOLD_PORT=8056; uv run python -m marigold_pipeline read --from direct` |

Set the same variable in the terminal of the sender.

### 4. The sender prints `nobody is listening: lost ...`

That is not an error. It is the fault this milestone is about. The reader is not running, so the direct link has nowhere to put the message. Start the reader first, or use `--to file`.

### 5. The numbers are doubled after you ran the two programs twice

The events file keeps everything, and a second run of the sender adds the whole day again.

**Fix:** start from nothing: `uv run python -m marigold_pipeline reset`. The `play` command and the drills do this by themselves.

## Shut it down

Only the two real programs keep running. Everything else ends by itself.

| You started | It keeps running | Stop it with |
|---|---|---|
| `python -m marigold_pipeline read ...` | The reader | Ctrl+C in its terminal |
| `python pipeline_live/server.py` | The live page | Ctrl+C in its terminal |
| A notebook | A Python kernel | Close the notebook, or **Shut Down Kernel** in VS Code |

### Free the disk space

| To remove | Command | What you lose |
|---|---|---|
| Everything the runs made | Delete the `data` folder in the project | Nothing. It is made again |
| The virtual environment | Delete the `.venv` folder | Nothing. `uv sync` makes it again |

## The drills

A drill is one command. It stops a part at a fixed moment of the stream, so everybody gets the same numbers. The notebooks call these same commands.

| Drill | Command | Result |
|---|---|---|
| Stop the reader for ten seconds, nothing between the scripts | `uv run python -m drills.stop_the_reader --milestone 1 --pipeline direct` | lost 4 |
| The same, with the file | `uv run python -m drills.stop_the_reader --milestone 1 --pipeline file` | lost 0, counted twice 0 |
| Crash the reader three times, count first | `uv run python -m drills.crash_the_reader --milestone 1 --save-place after` | counted twice 3 |
| The same, place first | `uv run python -m drills.crash_the_reader --milestone 1 --save-place before` | lost 3 |

## The scorecard

The same six factors are filled in at the end of every milestone. These were measured on macOS, Apple silicon, on 2026-11-28. Your numbers for fresh, fast and cost will differ a little.

| Factor | What was measured | Value |
|---|---|---|
| **Correct** | Lost, counted twice, wrong minute, on a quiet day | 0, 0, 5 |
| **Fresh** | Seconds from the event to a readable row: the middle value | 0.59 seconds |
| | The slowest 1 in 100: a phone that was offline | 146.4 seconds |
| **Fast** | Keeps up at | 2,000 transactions per second |
| | Falls behind at | 4,000 transactions per second |
| **Survives** | Stop the reader for ten seconds | lost 0, counted twice 0 |
| | Crash the reader three times | counted twice 3 |
| | Stop the store, stop the broker | Not drills yet: there is no separate store and no broker |
| **Cost** | Containers, memory, disk for the 90 minutes | 0 containers, 46 MB, 402 kB |
| | In a cloud, per month. **An estimate** | $3.07, one small server. See the note below |
| **Effort** | Moving parts, lines of our own code, things on-call must check | 4 parts, 228 lines, 3 checks |

What got better, and what got worse:

| Gets better | Gets worse, and why we pay it |
|---|---|
| Nothing is lost while the reader is down | A restart can now count twice, where before it could only lose. We pay it because lost money is worse than a number that is too high |

The cloud cost is always an estimate: a laptop cannot measure it. It is one small server (AWS EC2 t4g.nano) at $0.0042 an hour for 730 hours. The price was read on 2026-11-28 from https://instances.vantage.sh/aws/ec2/t4g.nano , a third-party page that lists AWS prices. AWS's own price page did not show the number when it was read, and the page does not name the region. The disk is not in the sum.

Every row, with its note and the command that measured it, is in [scorecard/scorecard.json](../../scorecard/scorecard.json) and on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html). To measure the row again on your own computer, from the project folder:

```sh
uv run python -m scorecard measure --milestone 1   # about six minutes: it plays five minutes of the stream at real speed
```

## The pages show real numbers

No number on the flow page or the recap page is typed by hand. A script plays the fixed stream through this milestone's real code, with each drill, and writes what happened into the pages. The flow page then plays the same 1,561 messages in your browser, and counts each one as many times as the real run did. A test fails when a page is out of date.

```sh
uv run python -m marigold_pipeline.flow_data
```

[![The recap page of milestone 1. Click to open it](../../images/m1_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_1_two_scripts/milestone_1_recap.html)

## Five things you learn

1. A message needs a place to wait. With nothing between two programs, the second must never stop.
2. A log is only added to, and never eaten. Reading takes nothing away.
3. A reader must remember its place. The place is called an offset.
4. Two writes to two places cannot be made safe by their order. Count first, and a crash counts twice. Save the place first, and a crash loses.
5. Hold every run against an answer key. No error was raised in any of these runs.

## New words

| Word | Meaning |
|---|---|
| **Event** | A record of one thing that happened, at one moment. It is never changed afterwards |
| **Stream** | Events that keep arriving, one after another, with no last one |
| **Batch and streaming** | Batch waits until the data is complete, then processes all of it. Streaming processes each event as it arrives |
| **Producer** | A program that sends events. Here it is the sender, which plays the phones |
| **Consumer** | A program that reads events and does something with them. Here it is the reader |
| **Long-running process** | A program with no last line. It runs until somebody stops it, or until it crashes |
| **Buffer** | A place where events wait between two programs, so that one can stop and the other loses nothing |
| **Log** | A file that is only added to at the end. Reading takes nothing away, so it can be read again from any place |
| **Offset** | A reader's place in a log: how far it has read |
| **At-least-once** | No event is lost, and an event can be counted twice. The reader counts first, then saves its place |
| **At-most-once** | No event is counted twice, and an event can be lost. The reader saves its place first, then counts |

Each word has an interview line in the project's [GLOSSARY.md](../../GLOSSARY.md).

## Test yourself

**1. The reader was down for ten seconds at lunchtime. Your manager asks: did we lose any transactions? What decides the answer?**

Where the messages waited. With nothing between the sender and the reader, the 4 messages of those ten seconds had no place to wait, and they are gone. With a file between them, the sender kept writing, the reader read the 4 lines when it came back, and nothing was lost.

**2. After a crash the reader counts a transaction twice. A teammate says: easy, save the place before you count. What do you say?**

Then a crash loses the transaction. In the drill with three crashes, the first order counts 3 twice and the second order loses 3. The count and the place are two writes to two files, and a crash can always fall between them. The order only chooses the fault.

**3. After a restart the dashboard has counted 2,312 transactions. The phones sent 1,561. No program printed an error. What happened?**

The reader started with no saved place. So it read the file from the top, and counted 751 transactions a second time. The file is not at fault: it kept everything, as a log must. The reader has to remember its offset.

## Still wrong

> One file on one disk, one reader. A second team cannot read it. It cannot be made faster. If the disk dies, the events die.

And a crash still counts a transaction twice. Milestone 2 replaces the file with Kafka: one log, many readers.
