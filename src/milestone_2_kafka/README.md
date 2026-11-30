# Milestone 2: Kafka, one log and many readers

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete.

This folder is self-contained. Nothing in it imports from another milestone. **It needs Docker.**

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html)**. Nothing to install. It first breaks the file of milestone 1 three ways (a dead disk, a busy day, a second team), then shows Kafka answering each one, then the faults Kafka brings with it. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_recap.html).

**New here?** Follow [Do this milestone, step by step](#do-this-milestone-step-by-step): set up once, then the notebooks guide you.

[![The flow page of milestone 2: a second reader on the same file counts every transaction twice. Click to open the live page](../../images/m2_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html)

## What was still wrong

Milestone 1 ended with this line:

> One file on one disk, one reader. A second team cannot read it. It cannot be made faster. If the disk dies, the events die.

| What is wrong | Who is hurt |
|---|---|
| The events are one file on one disk | Everybody. There is no second copy of the day's money |
| There is one reader, and a second one would count every line again | The payments lead, on the busiest day |
| A second team cannot read the file | The risk team, who want the same payments |
| The file only grows | The person on call when the disk is full |

## Why this milestone exists

Milestone 1 is right, on one laptop, on a quiet day. A real company breaks it in three ways, and the flow page plays each one before Kafka appears:

| The problem | What happens to the file | What it asks for | What Kafka calls it | Measured here |
|---|---|---|---|---|
| **The disk fails** | At 12:30 one hour of payments, 975 transactions and $10,952.01, are lines of one file. The disk goes, and the file and the store go with it. Nothing else ever had a copy | A second copy, on another machine | **Replication**: every partition is kept on two brokers | Broker 2 stopped while the stream played: lost 0 |
| **It gets busy** | One reader keeps up with 2,000 a second. A second reader on the same file reads every line too: 1,561 transactions are counted 3,122 times | A log split into parts, one reader per part | **Partitions**, and a **consumer group** | With a backlog: one reader 1,789 a second, three readers 3,078 |
| **A second team wants it** | The risk team needs every payment. Sharing our place, they take lines from us. With their own place, they run against our file on our machine | One log, and a place for every team | A **consumer group** per team, each with its own **offsets** | The risk team's group read all 1,562 messages from the start, from its own place |

Kafka is not added because it is popular. It is the log you built in milestone 1, with those three things added. It costs four containers and about 1.5 GB of memory, where milestone 1 used 46 MB, and it brings faults of its own, which the rest of this milestone measures.

**What you build:** the same pipeline, with Kafka in place of the file. A topic with three partitions on two brokers. A sender that gives every message its wallet as a key. Three readers in one consumer group. Postgres in place of SQLite, and a Grafana board in place of a printed table.

**The outcome:** a stopped broker loses nothing. Three readers share the work. With no key, **99** of 120 wallets are seen below zero, and wallet `W090` shows **-$34.60**. With the wallet as the key, **0** because of order. And you can count what is still wrong: three crashes count **62** transactions twice, a second reader that joins counts **12** twice, and one broken message stops a third of the dashboard: **254** transactions are never counted.

## Do this milestone, step by step

> 1. Check your tools (2 minutes) · 2. Get the project ready (once) · 3. Start the containers (about a minute; the first time, several minutes) · 4. Work through the eight notebooks (about ten minutes each) · 5. Run the tests (about four minutes) · 6. Open the pages · 7. Stop everything · 8. Next milestone

The notebooks are the guided part. This section gets you to notebook 01, and picks up again after notebook 08.

### Step 1. Check your tools

From this milestone on you need Docker as well as uv. Check both before anything else, so nothing fails halfway.

From the project folder:

```sh
uv --version
docker --version
docker compose version
```

**Wait until:** each prints one line. It takes a second.
**You should see:**

```
uv 0.8.12 (36151df0e 2025-08-18)
Docker version 28.3.0, build 38b7060
Docker Compose version v2.38.1-desktop.1
```

Your version numbers can be newer.
**If it goes wrong:** `command not found` means the tool is not installed. uv: the root README's [Set up](../../README.md#set-up). Docker: [Set up](#set-up) below, step 1 and step 2, click by click for macOS, Windows and Linux. `Cannot connect to the Docker daemon` means Docker is installed but not running: see [If something goes wrong](#if-something-goes-wrong), case 1.
**Next:** make the project's Python environment.

### Step 2. Get the project ready, once

This makes the virtual environment with every library the milestones use. Nothing is installed outside the project.

From the project folder:

```sh
uv sync
```

**Wait until:** you get your prompt back. When it was done before, it takes well under a second. The first time it downloads the libraries, which takes longer.
**You should see:**

```
Resolved 75 packages in 3ms
Audited 72 packages in 0.08ms
```

The first time, you see `Installed ... packages` instead of `Audited`.
**If it goes wrong:** run it from the project folder, the one with `pyproject.toml`, not from this milestone's folder.
**Next:** start Kafka, the store and the board, which every notebook talks to.

### Step 3. Start the containers

Every notebook of this milestone sends to and reads from a real Kafka, so it must be running before notebook 01.

From the project folder:

```sh
docker compose --profile m2 up -d
docker compose --profile m2 ps
```

**Wait until:** `ps` shows the four containers `Up`, and the first three `(healthy)`. That is about twenty seconds after `up`. The first time, Docker downloads about 1.8 GB of images, which can take several minutes. Run `ps` again until they are healthy. Grafana has no health check: `Up` is enough.
**You should see:** (trimmed to the four containers of this milestone)

```
NAME                  IMAGE                                     COMMAND                  SERVICE             CREATED        STATUS                   PORTS
marigold-dashboard    grafana/grafana:13.3.2                    "/run.sh"                dashboard           34 hours ago   Up 3 minutes             0.0.0.0:3050->3000/tcp, [::]:3050->3000/tcp
marigold-kafka-1      apache/kafka:4.4.0                        "/__cacert_entrypoin…"   kafka-1             34 hours ago   Up 3 minutes (healthy)   0.0.0.0:9192->9192/tcp, [::]:9192->9192/tcp
marigold-kafka-2      apache/kafka:4.4.0                        "/__cacert_entrypoin…"   kafka-2             34 hours ago   Up 3 minutes (healthy)   0.0.0.0:9193->9193/tcp, [::]:9193->9193/tcp
marigold-store        postgres:18.7                             "docker-entrypoint.s…"   store               34 hours ago   Up 3 minutes (healthy)   0.0.0.0:5460->5432/tcp, [::]:5460->5432/tcp
```

What each one is for: `marigold-kafka-1` and `marigold-kafka-2` are the two Kafka brokers, which keep the topic. `marigold-store` is Postgres, the store the readers write to. `marigold-dashboard` is Grafana, the board, at http://localhost:3050 (no login).
**If it goes wrong:** a port already in use, not enough memory, or a container that keeps restarting: see [If something goes wrong](#if-something-goes-wrong), cases 2 to 4.
**Next:** open the notebooks.

### Step 4. Work through the notebooks, in order

The notebooks are the lab: they build this milestone one idea at a time, and they guide every step from here.

From this milestone's folder, `src/milestone_2_kafka`:

```sh
uv run --with jupyterlab jupyter lab
```

This installs JupyterLab for this run only and opens your browser at the lab. The terminal keeps running: leave it open, and stop it with Ctrl+C when you finish the lab. Or, in VS Code: open a `.ipynb` file, choose **Select Kernel**, then **Python Environments**, and pick the project's `.venv`.

**Wait until:** the browser opens the lab. That is about 3 seconds when JupyterLab is already in uv's cache. The first time, uv downloads it, which takes longer.
**You should see:** (the token is hidden here)

```
[I 2026-11-30 21:00:39.973 ServerApp] http://localhost:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp]     http://127.0.0.1:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp] Use Control-C to stop this server and shut down all kernels (twice to skip confirmation).
```

**If it goes wrong:** if the browser does not open, copy the `http://localhost:8888/lab?token=...` line into it. If a cell fails with a connection error, or says `Kafka does not answer on localhost:9192`, the containers are not up: go back to step 3.
**Next:** open `notebooks/01_from_a_file_to_a_topic.ipynb`. Run the cells from top to bottom with Shift+Enter, and read as you go. When its last cell is done, go on to 02.

Each notebook starts with "Where we are" and ends with "What you now know". Each takes about ten minutes. All eight need the containers up. No notebook needs a second terminal: it starts what it needs, and stops it. Notebook 08 is the production version: it runs the whole milestone as one command, its drills and its scorecard row.

| Notebook | What you do | New words |
|---|---|---|
| `01_from_a_file_to_a_topic` | Meet the two brokers. Put messages in a topic, and read them back with their offsets | Broker, topic |
| `02_three_partitions` | Split the topic into three logs. See where order is kept, and where it is not | Partition |
| `03_the_key` | Send one wallet's messages with no key, and watch its balance go below zero. Then give them a key | Key |
| `04_a_group_of_readers` | Start two real readers. Watch Kafka share the partitions, and take them back | Consumer group, rebalance |
| `05_commit_and_lag` | Tell Kafka how far you are. Crash before you do. Read the number that says a reader is behind | Commit, lag |
| `06_two_brokers` | Stop a broker and lose nothing. See what the sender waits for | Replication, acks |
| `07_how_long_and_how_fast` | Watch a topic delete old messages. Send in batches, and measure it | Retention, compaction, batching |
| `08_the_production_version` | The same logic as a tested program. The scorecard. What is still wrong | |

Notebook 6 stops broker 2, and starts it again. If you stop the notebook halfway, start the broker yourself: `docker start marigold-kafka-2`.

**Next:** when notebook 08 is done, run the tests.

### Step 5. Run the tests

After notebook 08, the tests check the production code you just read: every planted case, the fault and, for case 3, the fix.

From this milestone's folder, `src/milestone_2_kafka`:

```sh
uv run pytest
```

**Wait until:** the last line. It takes about four minutes.
**You should see:** a last line that says `47 passed`.
**If it goes wrong:** if Kafka is not running, the tests are **skipped**, not failed, with one line that says what to type: start the containers (step 3) and run them again. Every test uses a space of its own, so the tests never change the board.

**Every planted case has two tests.** Case 3 has one for the fault (no key: -$34.60) and one for the fix (the key keeps the order). Cases 2, 4, 5 and 6 are not fixed here: each has a test for the fault, and its numbers must equal `answer_key/planted_cases.json`.

**Next:** see the whole milestone on the pages.

### Step 6. Open the pages

Now that you have built it, the pages show what you built, with real numbers.

- [The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html): play it again, and check you can say why a stopped broker loses nothing and why the key keeps one wallet in order.
- [The recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_recap.html): the scorecard, and three questions to answer without looking.
- The board, http://localhost:3050 : after `uv run python -m marigold_pipeline play` from this milestone's folder, `src/milestone_2_kafka`, it shows money paid per minute.

To measure the scorecard row again, from the project folder: `uv run python -m scorecard measure --milestone 2`. It takes about ten minutes.

**Next:** stop what is running.

### Step 7. Stop everything

Kafka, Postgres and Grafana keep running and keep using about 1.5 GB of memory until you stop them.

In the Jupyter terminal: Ctrl+C (twice to skip the question). Then, from the project folder:

```sh
docker compose --profile m2 stop   # keeps everything for next time; start again with: docker compose --profile m2 start
docker compose --profile m2 down   # or: removes the containers, keeps the data; the next "up" recreates them
```

**You should see:** `docker compose --profile m2 ps` lists no running containers. More in [Shut it down](#shut-it-down).
**Next:** the next milestone.

### Step 8. Next

[Milestone 3](../milestone_3_counted_once/README.md) makes every transaction count once: after any restart this milestone counts some twice, and one broken message stops its partition for ever.

## Every command, for later

Every command of this milestone, in one place. From this milestone's folder, `src/milestone_2_kafka`, unless the comment says the project folder. `play` runs the whole day through Kafka, three readers and Postgres. It gives the same numbers every time.

```sh
uv run python -m marigold_pipeline play                                    # a quiet day. Five to ten seconds
uv run python -m marigold_pipeline play --no-key --drill stop-one-reader   # 99 wallets below zero. Five to ten seconds
uv run python -m marigold_pipeline play --drill stop-one-reader            # the key keeps the order. Five to ten seconds
```

The first prints:

```
pipeline: sender -> Kafka, 3 partitions, the wallet is the key -> readers -> Postgres. Commit every 50
drill:    A quiet day: nothing is stopped

  sent by the phones            1562
  counted by the readers        1562
  readers started                  3   crashed 0
  wallets seen below zero          1   W011: -$15.31

compare: the dashboard against the answer key

  lost               0   transactions the dashboard never counted
  counted twice      1   transactions counted more than once
  wrong minute       5   payments counted in a minute that is not their own
```

**Counted twice is 1 on a quiet day.** From this milestone the app sends one payment twice, four seconds apart, with the same id: `W011-0004`, $15.95. Both messages are valid, and this reader counts both. Milestone 3 fixes it.

The same code as real, long-running programs. Use three or four terminals:

```sh
uv run python -m marigold_pipeline read --name reader-1   # terminal 1. Runs until Ctrl+C
uv run python -m marigold_pipeline read --name reader-2   # terminal 2: watch reader-1 give up a partition. Runs until Ctrl+C
uv run python -m marigold_pipeline send --speed 60        # terminal 3: one minute of the stream each second
```

And commands that only look:

```sh
uv run python -m marigold_pipeline lag                        # how far behind the readers are, per partition
uv run python -m marigold_pipeline dashboard --minute 12:20   # the tables, as text
uv run python -m marigold_pipeline compare                    # the three counts
uv run python -m marigold_pipeline reset                      # an empty topic and empty tables
```

The tests, the pages and the scorecard:

```sh
uv run pytest                                  # every test of this milestone. About four minutes; skipped if Kafka is down
uv run python -m marigold_pipeline.flow_data   # writes real numbers into the two pages. About a minute
uv run python -m scorecard measure --milestone 2   # from the project folder: the scorecard row. About ten minutes
```

## The numbers

| Notebooks | Tests | Drills | Planted cases seen | Planted cases fixed | New words | Docker containers |
|---|---|---|---|---|---|---|
| 8 | 47 | 9 | 5 | 1 | 13 | 4 |

Case 3, the wrong order, is fixed here. Cases 2, 4, 5 and 6 are seen here, and fixed in milestone 3.

## The pipeline diagram

The same five places as in every milestone: **Phones → Transport → Processor → Store → Dashboard**.

**Where milestone 1 left it.** The fault is marked where it happens.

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

**Where this milestone leaves it.** The changed places are highlighted.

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

## Read it in this order

1. **[The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html)**: open it in a browser first.
2. [docs/BRD.md](docs/BRD.md): what the business needs and why.
3. [docs/HLD.md](docs/HLD.md): Kafka as the file of milestone 1, with four things added.
4. [docs/LLD.md](docs/LLD.md): the containers, the settings, the commands, the drills. Keep it open for the next two steps.
5. The notebooks in `notebooks/`, from `01` to `08`.
6. The code in `marigold_pipeline/` and `tests/`.
7. **[The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_flow.html)** again, to check what you learned.
8. [The recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_recap.html): a look back, the scorecard, and three questions.

## What is in this folder

| Folder or file | Holds |
|---|---|
| [docs/](docs/) | [BRD](docs/BRD.md), [HLD](docs/HLD.md) and [LLD](docs/LLD.md), each with the pipeline diagram |
| `notebooks/` | The lab: eight notebooks, run in order, plus `lab_helpers.py` |
| `marigold_pipeline/` | The production code: `sender`, `reader`, `store`, `kafka_tools`, `scripts`, `pipeline` |
| `tests/` | Tests for the production code |
| `milestone_2_flow.html` | The whole pipeline at this milestone, running, with real transactions |
| `milestone_2_recap.html` | The closing page |

Shared, in the project folder: `docker-compose.yml`, [dashboard/](../../dashboard/) (the Grafana board), [generator/](../../generator/), [answer_key/](../../answer_key/), [compare/](../../compare/), [drills/](../../drills/), [scorecard/](../../scorecard/).

## Set up

Take this slowly. Docker is the hardest part of the project to install, and you do it once. After every step there is one command that proves the step worked.

**Tested on:** macOS on Apple silicon, with Docker Desktop. The Windows and Linux steps follow Docker's own instructions, and I have not run them on a clean machine. If a screen looks different, trust the screen.

### What you need, and how big it is

| Thing | Size | Time |
|---|---|---|
| Milestone 1's set-up: Git, Python 3.12, [uv](https://docs.astral.sh/uv/) | Small | Done already |
| Docker | About 2 GB to install | 10 to 20 minutes |
| The Kafka image | About 0.6 GB to download | A few minutes, once |
| The Postgres and Grafana images | About 1.2 GB together | A few minutes, once |
| Memory for Docker | At least 4 GB. This milestone uses about 1.5 GB | |
| Free disk | 6 GB is comfortable | |

### Step 1: Install Docker

Docker runs a program in a **container**: a small sealed box with everything the program needs. You install Docker once, and Kafka, Postgres and Grafana then need no installing at all.

#### macOS

1. Open https://www.docker.com/products/docker-desktop/ and download **Docker Desktop for Mac**. Choose **Apple silicon** for a Mac with an M1 chip or newer, or **Intel chip** for an older Mac. To find out which you have: Apple menu, **About This Mac**.
2. Open the downloaded `.dmg` file. Drag the Docker icon onto the Applications folder.
3. Open **Docker** from Applications. macOS asks if you are sure: choose **Open**.
4. Docker asks you to accept its terms: choose **Accept**. It may ask for your Mac's password.
5. It asks you to sign in. You can choose **Skip**. No account is needed.
6. Wait until the whale icon in the menu bar stops moving. Docker is now running.

#### Windows

Docker on Windows runs inside **WSL 2**, a small Linux that Windows provides. Install WSL 2 first, then Docker.

1. Click Start, type `PowerShell`, right-click **Windows PowerShell**, and choose **Run as administrator**.
2. Type `wsl --install` and press Enter. Wait until it finishes.
3. **Restart the computer.** This is not optional.
4. After the restart, a window named Ubuntu opens by itself. It asks for a new username and a password. Choose anything, and remember it. The password does not show while you type.
5. Open https://www.docker.com/products/docker-desktop/ and download **Docker Desktop for Windows**.
6. Run the installer. Keep **Use WSL 2 instead of Hyper-V** ticked.
7. When it finishes, choose **Close and log out**, then log in again.
8. Open **Docker Desktop** from the Start menu. Accept the terms. You can skip the sign-in.
9. Wait until the bottom-left corner of the Docker window says **Engine running**.

Use **PowerShell** for every command in this project.

#### Linux

These lines install Docker Engine with Docker's own script, on Ubuntu and Debian. For other systems, follow https://docs.docker.com/engine/install/.

```sh
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh
sudo usermod -aG docker $USER
```

The last line lets you run Docker without `sudo`. **Log out and log in again** for it to take effect.

#### Prove it, on every system

```sh
docker --version
docker compose version
docker run --rm hello-world
```

The first two print a version number. The third prints `Hello from Docker!`.

### Step 2: Give Docker enough memory

| System | Where |
|---|---|
| macOS | Docker Desktop, the gear icon, **Resources**, **Memory**. Set 4 GB or more, then **Apply & restart** |
| Windows | Docker uses WSL's memory, which is half of your computer's by default. With 8 GB or more in the computer you need to change nothing |
| Linux | Docker uses the computer's memory directly. Nothing to set |

**Prove it:**

```sh
docker info --format "{{.MemTotal}}"
```

It prints a number of bytes. It should be above 4000000000.

### Step 3: Start Kafka, the store and the board

From the project folder:

```sh
uv sync
docker compose --profile m2 up -d
```

The first time, this downloads three images. Lines of text scroll by, and for a while a line may not move. That is the download.

**Prove it:**

```sh
docker compose --profile m2 ps
```

Four containers are listed. After about twenty seconds the first three say `(healthy)`.

| Container | What it is | Where |
|---|---|---|
| `marigold-kafka-1` | Kafka broker 1, and the controller | `localhost:9192` |
| `marigold-kafka-2` | Kafka broker 2 | `localhost:9193` |
| `marigold-store` | Postgres: the store | `localhost:5460` |
| `marigold-dashboard` | Grafana: the board | http://localhost:3050 , no login |

### Step 4: Play one day through it

From this milestone's folder:

```sh
uv run python -m marigold_pipeline play
```

It takes a few seconds, and ends with `lost 0` and `counted twice 1`.

**Prove it:** open http://localhost:3050 . The board shows money paid per minute, for 11:30 to 13:00 on 27 November 2026.

![The Grafana board, filled by one run of this milestone](../../images/dashboard.png)

### Step 5: Open the notebooks

In VS Code, open a notebook from `notebooks/`, choose **Select Kernel**, then **Python Environments**, and pick this project's `.venv`.

## If something goes wrong

### 1. Docker is not running

```
Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?
```

On Windows the message names a pipe: `open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified`.

**Fix:** open Docker Desktop and wait until the whale stops moving, or the window says **Engine running**. On Linux: `sudo systemctl start docker`.

### 2. A port is already in use

```
Error response from daemon: ... Bind for 0.0.0.0:3050 failed: port is already allocated
```

Another program uses that port. Give this project another one:

| System | Command |
|---|---|
| macOS, Linux | `MARIGOLD_GRAFANA_PORT=3051 docker compose --profile m2 up -d` |
| Windows (PowerShell) | `$env:MARIGOLD_GRAFANA_PORT=3051; docker compose --profile m2 up -d` |

The other ports have the variables `MARIGOLD_PG_PORT`, `MARIGOLD_KAFKA_PORT_1` and `MARIGOLD_KAFKA_PORT_2`. If you move the store or Kafka, tell the programs too: `MARIGOLD_STORE=postgresql://marigold:marigold@localhost:5461/marigold` and `MARIGOLD_KAFKA=localhost:9292,localhost:9293`.

### 3. Not enough memory

A container is gone, and this shows why:

```sh
docker compose --profile m2 ps -a
```

```
marigold-kafka-1   ...   Exited (137)
```

Code 137 means the container was stopped because memory ran out.

**Fix:** give Docker more memory (step 2). Close other heavy programs. Then `docker compose --profile m2 up -d`.

### 4. A container keeps restarting

```sh
docker compose --profile m2 logs kafka-2 --tail 30
```

Read the last lines. If broker 2 says it cannot reach `kafka-1:9093`, broker 1 is not up yet: wait twenty seconds. If the two brokers say `The Cluster ID ... doesn't match`, an old volume is left from another try: `docker compose --profile m2 down -v`, then start again. That deletes the data.

### 5. A command cannot reach Kafka

```
Kafka does not answer on localhost:9192.
Start it from the project folder:  docker compose --profile m2 up -d
```

Every command of this milestone prints this when Kafka is not there. If the containers are up and it still appears, wait twenty seconds: Kafka starts slower than its container.

### 6. The board is empty

The board reads the space `m2`. Fill it: `uv run python -m marigold_pipeline play`, from this folder. The notebooks and the tests use other spaces on purpose, so they never change the board.

## Shut it down

Nothing here stops by itself. From the project folder:

| You started | It keeps running | Stop it with |
|---|---|---|
| `docker compose --profile m2 up -d` | Four containers | `docker compose --profile m2 down` |
| `python -m marigold_pipeline read ...` | A reader | Ctrl+C in its terminal. It commits, and leaves the group |
| A notebook | A Python kernel | Close the notebook, or **Shut Down Kernel** in VS Code |

**Prove it:** `docker compose --profile m2 ps` lists no containers.

`down` stops and removes the containers, and **keeps your data**. To pause without removing anything: `docker compose --profile m2 stop`, and later `start`.

### Free the disk space

| To remove | Command | What you lose |
|---|---|---|
| The topics and the tables | `docker compose --profile m2 down -v` | Every message and every table. The next run starts empty |
| The images, about 1.8 GB | `docker rmi apache/kafka:4.4.0 postgres:18.7 grafana/grafana:13.3.2` | Nothing but disk space. The next start downloads them again |
| The virtual environment | Delete the `.venv` folder | Nothing. `uv sync` makes it again |

To see how much disk Docker uses: `docker system df`.

## The drills

| Drill | Command | Result |
|---|---|---|
| A quiet day | `uv run python -m marigold_pipeline play` | lost 0, counted twice 1 |
| No key, one reader stopped for ten seconds | `... play --no-key --drill stop-one-reader` | 99 wallets below zero. `W090`: -$34.60 |
| The same, with the wallet as the key | `... play --drill stop-one-reader` | 0 below zero because of order |
| Stop all three readers for ten seconds | `uv run python -m drills.stop_the_reader --milestone 2` | lost 0 |
| Crash the reader three times | `uv run python -m drills.crash_the_reader --milestone 2` | counted twice 63 |
| A second reader joins the group | `... play --drill a-reader-joins` | counted twice 13 |
| One message is cut off | `... play --drill a-broken-message` | lost 254, counted twice 144 |
| Stop a broker, on real time | `uv run python -m drills.stop_the_broker --milestone 2` | lost 0, counted twice 0 |
| Stop the store, on real time | `uv run python -m drills.stop_the_store --milestone 2` | lost 0, counted twice about 90 |

The last two run on your computer's clock, with three real readers, and take about a minute each. Their numbers differ a little from run to run.

## The scorecard

The same six factors as in milestone 1. These were measured on macOS, Apple silicon, on 2026-11-29.

| Factor | What was measured | Milestone 1 | Milestone 2 |
|---|---|---|---|
| **Correct** | Lost, counted twice, wrong minute, on a quiet day | 0, 0, 5 | 0, **1**, 5 |
| | Wallets below zero because of order | | 0. With no key: 99 |
| **Fresh** | The middle value | 0.59 seconds | 0.68 seconds |
| | The slowest 1 in 100: a phone that was offline | 146.4 seconds | 146.4 seconds |
| **Fast** | Keeps up at, and falls behind at | 2,000 and 4,000 a second | 3,000 and 4,000 a second |
| | With a backlog waiting | | 3,078 a second with three readers, 1,789 with one |
| **Survives** | Stop the reader for ten seconds | lost 0 | lost 0 |
| | Crash the reader three times | counted twice 3 | counted twice **63** |
| | A second reader joins | | counted twice 13 |
| | One message is not valid | | lost 254, counted twice 144 |
| | Stop the store | Not a drill | lost 0, counted twice 91 |
| | Stop the broker | Not a drill | lost 0, counted twice 0 |
| **Cost** | Containers, memory, disk for the 90 minutes | 0, 46 MB, 402 kB | 4, **1,479 MB**, 1,856 kB |
| | In a cloud, per month. **An estimate** | $3.07 | $42.92 |
| **Effort** | Moving parts, lines of our own code, things on-call must check | 4, 228, 3 | 6, 319, 6 |

| Gets better | Gets worse, and why we pay it |
|---|---|
| The log is on two brokers: a stopped broker loses nothing | Four containers and about 1.5 GB of memory, where there were none. That is what a log that survives a machine costs |
| Three readers share the work, and one wallet stays in order | A crash counts 62 twice, where it counted 3. The reader commits every 50 messages, for speed |
| Any other team can read the same log, from its own place | Six things to check when on call, where there were three |

One thing in this table is smaller than you might expect, and it is left in. Three readers are faster than one, but not three times: with a backlog waiting they count 3,078 a second, and one reader counts 1,789. All three write to the same Postgres for every transaction, and wait for the same disk. Partitions let you add readers. They do not make the store faster.

The cloud cost is an estimate: three small servers (AWS EC2 t4g.small) and one smaller, at prices read on 2026-11-28 from https://instances.vantage.sh/aws/ec2/t4g.small , a third-party page that lists AWS prices and does not name the region. Disks and network are not in the sum.

Every row, with its note and the command that measured it, is on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html). To measure the row again, from the project folder:

```sh
uv run python -m scorecard measure --milestone 2   # about ten minutes
```

## The pages show real numbers

A script plays the fixed stream seven times through Kafka and this milestone's real readers, and writes what happened into the pages. A test fails when a page is out of date.

```sh
uv run python -m marigold_pipeline.flow_data   # about a minute
```

[![The recap page of milestone 2. Click to open it](../../images/m2_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_2_kafka/milestone_2_recap.html)

## Five things you learn

1. Kafka is the file of milestone 1, copied, split and shared. A partition is a log, an offset is a place, and a commit is saving the place.
2. Order is kept inside one partition, and nowhere else. So everything that needs an order must have the same key.
3. A consumer group shares the work, and a rebalance moves it. Whatever was counted and not committed is counted again.
4. How often you commit is a price list: every message is slow and safe, every fifty is fast and costs fifty in a crash.
5. Lag is the health number. Look at it before anything else.

## New words

| Word | Meaning |
|---|---|
| **Broker** | One Kafka server. It keeps partitions on its disk, and answers senders and readers |
| **Topic** | A named stream of messages in Kafka. Here it is `transactions` |
| **Partition** | One of the logs a topic is split into. Order is kept inside a partition, and nowhere else |
| **Key** | A value sent with a message. The same key always goes to the same partition |
| **Consumer group** | Readers with the same group name. Kafka gives each partition to one reader of the group |
| **Rebalance** | Kafka hands the partitions out again, because a reader joined, left or died |
| **Commit** | A reader tells Kafka how far it has counted. After a restart, reading starts from the last commit |
| **Lag** | The number of messages in a partition that a group has not committed yet |
| **Replication** | Every partition is kept on more than one broker. One copy is the leader, and the others follow |
| **Acks** | What the sender waits for before it calls a message sent: nothing, the leader, or every copy that is in step |
| **Retention** | The rule for how long a topic keeps its messages: by age, by size, or for ever |
| **Compaction** | A topic that keeps only the newest message of every key |
| **Batching** | The sender collects messages for a few milliseconds and sends them together, often compressed |

Each word has an interview line in the project's [GLOSSARY.md](../../GLOSSARY.md).

## Test yourself

**1. A customer adds $50.00 and pays $36.40 one second later. The dashboard shows their balance at -$34.60 for ten seconds. Nothing was lost, and nothing was counted twice. What happened?**

The two messages were in two partitions, and the reader of one partition was behind. Order is kept only inside a partition. The messages were sent with no key, so Kafka spread one wallet over all three partitions. Send them with the wallet as the key: then both are in the same partition, and they are read in the order they were sent.

**2. A reader crashes. After the restart, 30 transactions are on the dashboard twice. In milestone 1 a crash cost one. A teammate wants to commit after every message again. What do you tell them?**

That it is a trade, and to measure it. The reader commits every 50 messages, because a commit is a call to Kafka over the network. Committing every message brings the cost of a crash back to 1, and makes every message slower. And 1 is still not 0: the real fix is a reader for which the same transaction twice changes nothing. That is milestone 3.

**3. At 12:27 one third of the dashboard stops moving. The other two thirds are fine. The lag of partition 0 grows, and the lag of partitions 1 and 2 is zero. What do you look for?**

One message in partition 0 that the reader cannot read. The reader fails on it, is started again, reads from its last commit, and fails on the same message again. Everything behind it waits: 254 transactions by the end of the day. Restarting does not help, and it counts the messages before it again each time. The partition needs a way to set that one message aside.

## Still wrong

> After any restart some transactions are counted twice. And one broken message stops its partition for ever.

Four things now count twice: a crash, a rebalance, a restart after the store was down, and the app's own retry. Milestone 3 makes every transaction count once.
