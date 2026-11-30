# Milestone 4: The message changes shape

**Status:** Done. Design documents, lab notebooks, production code, tests, drills, the scorecard row, flow page and recap page are complete.

This folder is self-contained. Nothing in it imports from another milestone. **It needs Docker**: milestone 3's containers and a schema registry.

**[▶ Open the live page of this milestone](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_flow.html)**. Nothing to install. It plays the app team's releases on milestone 3's pipeline (a new field, a rename, cents where dollars were meant), then the schema, the registry and the contract, the proof, and the price. Afterwards: [the recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_recap.html).

**New here?** Follow [Do this milestone, step by step](#do-this-milestone-step-by-step): set up once, then the notebooks guide you.

[![The flow page of milestone 4: the app renames a field, and every message after the release is set aside. Click to open the live page](../../images/m4_flow.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_flow.html)

## What was still wrong

Milestone 3 ended with this line:

> The app team adds a field and renames another. Our reader breaks, or worse, reads empty values and carries on.

## Why this milestone exists

The app team releases every week. Each release below was played through milestone 3's own code, and measured:

| The release | Milestone 3, measured | What it asks for | The word | Milestone 4, measured |
|---|---|---|---|---|
| **12:30: a new field**, `channel` | Lost 0, by luck: nobody checked the change | The shape written down, and a rule | **Schema**, **default value** | Version 2 accepted by the registry. Lost 0 |
| **12:35: `amount` renamed** `amount_cents` | **472** transactions set aside and never counted: the last third of the day | Refuse a breaking change before it ships | **Schema registry**, **compatibility** | Version 3 refused. No message is ever sent in it. Never counted 0 |
| **12:35: cents in `amount`** | Lost 0, counted twice 0, every check green, and **115** dashboard cells wrong, 63 wallets below zero | Rules about what a value means | **Data contract** | 472 set aside with the rule they broke. Wrong cells **0**. Fixed and sent again: lost 0 |

The shape of a message is a promise between two teams. This milestone writes it down.

**What you build:** a sender that writes Avro with a registered schema and ships a new version only if the registry accepts it, readers that read each message by its schema id and check it against the data contract, and the registry itself.

## Do this milestone, step by step

> 1. Check your tools (2 minutes) · 2. Get the project ready (once) · 3. Start the containers (about a minute; longer the first time) · 4. Work through the six notebooks · 5. Run the tests · 6. Open the pages · 7. Stop everything · 8. Next milestone

### Step 1. Check your tools

This milestone needs uv and Docker. Check them before anything else, so nothing fails halfway.

From any folder:

```sh
uv --version
docker --version
docker compose version
```

**Wait until:** each line answers, at once.

**You should see:**

```
uv 0.8.12 (36151df0e 2025-08-18)
Docker version 28.3.0, build 38b7060
Docker Compose version v2.38.1-desktop.1
```

**If it goes wrong:** `command not found` means the tool is not installed. The root README's [Set up](../../README.md#set-up) installs uv, and [milestone 2's Set up](../milestone_2_kafka/README.md#set-up) installs Docker click by click. If `docker` answers but later commands say `Cannot connect to the Docker daemon`, start Docker Desktop and wait for it to say it is running.

**Next:** get the project's Python packages, once.

### Step 2. Get the project ready, once

One virtual environment serves every milestone. Nothing is installed outside the project.

From the project folder:

```sh
uv sync
```

**Wait until:** the prompt comes back. Already done for an earlier milestone, it takes well under a second. The first time, uv downloads the packages, which takes longer.

**You should see:**

```
Resolved 75 packages in 4ms
Audited 72 packages in 0.07ms
```

**If it goes wrong:** run it from the project folder, the one with `pyproject.toml`, not from this milestone's folder.

**Next:** start the containers the notebooks talk to.

### Step 3. Start the containers

Every notebook sends to Kafka, and from notebook 02 on asks the schema registry, so these must be up first.

From the project folder:

```sh
docker compose --profile m4 up -d
docker compose ps
```

**Wait until:** `docker compose ps` shows the five containers `Up ... (healthy)`. Grafana has no health check: `Up` is enough. The first time, Docker downloads the images, which can take several minutes. After that, about one minute.

**You should see** (trimmed to the five containers of this milestone):

```
NAME                 STATUS
marigold-dashboard   Up 3 minutes
marigold-kafka-1     Up 3 minutes (healthy)
marigold-kafka-2     Up 3 minutes (healthy)
marigold-schemas     Up 3 minutes (healthy)
marigold-store       Up 3 minutes (healthy)
```

`marigold-kafka-1` and `marigold-kafka-2` are Kafka's two brokers, `marigold-store` is Postgres, `marigold-dashboard` is the board (Grafana, at http://localhost:3050, no login), and `marigold-schemas` is the schema registry, new in this milestone.

**If it goes wrong:** a port already in use means another program holds it; the root README's [Set up](../../README.md#set-up) lists the ports. A container that stays `(health: starting)` for more than two minutes: run `docker compose logs <its name>` and read the last lines.

**Next:** the notebooks, with everything running.

### Step 4. Work through the notebooks, in order

The notebooks are the milestone. They build each idea in small cells, with the containers answering.

From this milestone's folder, `src/milestone_4_schemas`:

```sh
uv run --with jupyterlab jupyter lab
```

This installs JupyterLab for this run only and opens your browser at the lab. The terminal keeps running: leave it open, and stop it with Ctrl+C when you finish the lab. Or, in VS Code: open a `.ipynb` file, choose "Select Kernel", and pick the project's `.venv`.

**Wait until:** the lab opens in your browser, about 3 seconds once JupyterLab is in uv's cache. The first time, uv downloads it, which takes longer.

**You should see** (the token is hidden here):

```
[I 2026-11-30 21:00:39.973 ServerApp] http://localhost:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp]     http://127.0.0.1:8888/lab?token=...
[I 2026-11-30 21:00:39.973 ServerApp] Use Control-C to stop this server and shut down all kernels (twice to skip confirmation).
```

Then open `notebooks/01_a_schema.ipynb`, run the cells from top to bottom with Shift+Enter, read as you go, and go on to 02 when its last cell is done. Each notebook starts with "Where we are" and ends with "What you now know". Notebook 06 is the production version: it runs the whole milestone as one command, its drills and its scorecard row. All six notebooks need the containers of step 3.

| Notebook | What you do | Words |
|---|---|---|
| `01_a_schema` | Write the shape of a message down in Avro. Encode one message, and weigh it against JSON | Schema, serialisation format |
| `02_the_registry` | Keep every version under one name. See the schema id in front of every message | Schema registry, schema evolution |
| `03_which_change_is_safe` | Ask the registry about three changes: a new field with a default, one without, and a rename | Compatibility, default value, breaking change |
| `04_who_releases_first` | An old reader meets a new message, and a new reader an old one | Release order |
| `05_the_data_contract` | Cents where dollars were meant: valid to the schema, caught by the contract, fixed and sent again | Data contract |
| `06_the_production_version` | The same logic as a tested program. The releases as drills. The scorecard | |

**If it goes wrong:** if the browser does not open, copy the `http://localhost:8888/lab?token=...` line into it. If a cell fails with a connection error, the containers are not up: go back to step 3.

**Next:** when notebook 06 is done, run the tests to prove the code holds.

### Step 5. Run the tests

The tests check the sender, the readers, the registry rules and the contract against the real containers.

From this milestone's folder, `src/milestone_4_schemas`:

```sh
uv run pytest
```

**Wait until:** the last line, about five minutes.

**You should see:** a last line that says `32 passed`.

**If it goes wrong:** `32 skipped` means Kafka or Postgres is not running: every test is skipped with one line saying how to start them. Go back to step 3, then run the tests again.

**Next:** see what you built on the pages.

### Step 6. Open the pages

The pages show the same story without a terminal, so you can check what you saw in the notebooks.

- [The flow page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_flow.html): watch the rename at 12:35 refused by the registry, and the cents caught by the contract.
- [The recap page](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_recap.html): the words, the numbers, and what it cost.

To measure the scorecard row again, run `uv run python -m scorecard measure --milestone 4` from this milestone's folder. It takes about twenty minutes.

**Next:** stop what is running.

### Step 7. Stop everything

The containers keep running, and using memory, until you stop them.

Press Ctrl+C in the Jupyter terminal (twice to skip the question). Then, from the project folder:

```sh
docker compose --profile m4 stop   # stops the containers and keeps them for next time
docker compose --profile m4 down   # or: removes the containers; the next run recreates what it needs
```

**Next:** the next milestone.

### Step 8. Next milestone

[Milestone 5](../milestone_5_spark/README.md) fixes what is still wrong here: a phone that was offline puts its money in the wrong minute, and every check is one call to Postgres.

## Every command, for later

From the project folder, once: `uv sync` and `docker compose --profile m4 up -d`. Then from this milestone's folder, `src/milestone_4_schemas`:

```sh
uv run python -m marigold_pipeline play --releases                         # the new field accepted, the rename refused
uv run python -m marigold_pipeline play --releases --cents                 # cents caught by the contract
uv run python -m marigold_pipeline play --releases --cents --replay-fixed  # fixed, sent again, counted once
uv run python -m marigold_pipeline play --drill crash-the-reader           # milestone 3's drills still hold in Avro
uv run python -m marigold_pipeline replay --list                           # the dead-letter queue, by reason
uv run python -m scorecard measure --milestone 4                           # the scorecard row, about twenty minutes
uv run pytest                                                              # the tests; need the m4 containers; about five minutes
```

The registry answers at `http://localhost:8091/subjects`. It is Confluent Schema Registry, free to run under the Confluent Community License, which is not an open-source licence. Apicurio Registry is the open-source choice.

## The numbers

| Notebooks | Tests | Drills | Planted cases fixed | New words | Docker containers |
|---|---|---|---|---|---|
| 6 | 32 | 4 | 2 | 9 | 5 |

Cases 8 (the app adds a field) and 9 (the app renames `amount` and sends cents) are fixed here.

[![The recap page of milestone 4. Click to open it](../../images/m4_recap.png)](https://vijaysngrajput.github.io/Live_Transactions/src/milestone_4_schemas/milestone_4_recap.html)

## The pipeline diagram

**Where milestone 3 left it.**

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b><br/>❌ any shape of JSON"]:::fault --> T["Transport<br/><b>Kafka</b>"]
    T --> R["Processor<br/><b>three readers</b><br/>❌ guess the shape"]:::fault
    R --> S[("Store<br/><b>Postgres</b>")] --> D["Dashboard<br/><b>Grafana</b>"]
    classDef fault fill:#f6e1dc,stroke:#a23b2a
```

**Where this milestone leaves it.** The second side strip, the schema registry, is lit.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b><br/>Avro, a registered schema"]:::changed --> T["Transport<br/><b>Kafka</b>"]
    T --> R["Processor<br/><b>three readers</b><br/>the schema by its id, the contract"]:::changed
    R --> S[("Store<br/><b>Postgres</b>")] --> D["Dashboard<br/><b>Grafana</b>"]
    P -. "register a new version" .-> G["Schema registry<br/><b>every version, and the rule</b>"]:::changed
    R -. "fetch the version by its id" .-> G
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## The versions

The rule is **backward compatibility**: a new version must read every message written in the version before it. So the readers are released first, then the app.

| Version | The change | The registry |
|---|---|---|
| 1 | The eight fields of milestones 1 to 3 | Registered at the start |
| 2 | A new field, `channel`, with the default `"unknown"` | Accepted |
| 3 | `amount` renamed `amount_cents`, a whole number, no default | Refused: it could not read older messages |

## What changed, and what it cost

Milestone 3 next to milestone 4. Every number is on [the scorecard page](https://vijaysngrajput.github.io/Live_Transactions/scorecard/scorecard.html), with the command that measures it again.

| The question | Milestone 3 | Milestone 4 | |
|---|---|---|---|
| The app renames `amount`: never counted | 472 | 0 | better |
| The app sends cents: wrong dashboard cells | 115 | 0 | better |
| One message, on average | 223 bytes, JSON | 92 bytes, Avro | better |
| How old is the number? (half within) | 0.67 s | 0.7 s | about the same |
| 30,000 messages wait: one reader counts | 1,561 a second | 1,499 a second | worse: the price |
| Containers, memory | 4, 1,504 MB | 5, 1,880 MB | worse: the price |
| Things on call must check | 7 | 8 | worse: the price |
| Lines of our own code | 472 | 586 | worse: the price |

No rule catches every wrong meaning. The contract here catches cents in a field of dollars. It would not catch a payment of $50 sent as $5.00.

## New words

| Word | Meaning |
|---|---|
| **Schema** | The written shape of a message: its fields, their types, and a default for a field that may be missing |
| **Serialisation format** | How a message is turned into bytes. JSON carries field names. Avro carries only values, and needs the schema to be read |
| **Schema registry** | A service that keeps every version of a schema, and refuses a new version that breaks the rule |
| **Schema evolution** | Changing the shape of a message over time, version by version, without breaking the readers |
| **Compatibility** | The rule for a new version. Backward: it reads older messages. Forward: older readers read it. Full: both |
| **Default value** | The value a reader uses for a field the message does not have. It makes a new field safe |
| **Breaking change** | A change after which some reader cannot read some message: a field renamed, removed with no default, or given a new type |
| **Data contract** | The written agreement between the team that writes a message and the teams that read it: the schema, and rules about what values mean |
| **Release order** | Who ships first. Under backward compatibility, the readers, so they know a version before its first message arrives |

Each word has an interview line in the project's [glossary](../../GLOSSARY.md).

## What is still wrong

> We add up by the minute a message arrives, so a phone that was offline puts its money in the wrong minute. And every check is one call to Postgres per transaction.

Milestone 5: event time, windows, the watermark, and state that lives next to the key, with PySpark Structured Streaming.
