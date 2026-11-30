# Kafka and Kinesis: the comparison page

**[▶ Open the comparison page](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html)**. Nothing to install. It answers the last question of the interview table: *Kafka or Kinesis, and why?*

**New here?** Follow [Do it, step by step](#do-it-step-by-step): set up once, then run the drills yourself.

[![The comparison page: the fixed stream going into three Kinesis shards by the MD5 of each wallet, read by three readers that keep their place in a lease table. Click to open it](../images/comparison.png)](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html)

Milestone 3's pipeline, with Kafka swapped for Amazon Kinesis. The store, the id check, the compare script and the drills are the same. Only the transport changed: a stream with shards in place of a topic with partitions, a lease table in DynamoDB in place of a consumer group, and a checkpoint in place of a committed offset. Then the Spark job of milestone 5 and the Flink job of milestone 6 read the same stream, with only their source swapped.

The page has four parts:

1. **The same pipeline on Kinesis.** What changed in the code, what was kept, and every drill on both: the Kafka numbers from the scorecard, the Kinesis numbers measured here.
2. **The words, side by side.** Twelve ideas, each name linked to the page of the Kafka or AWS documentation that says it.
3. **What the emulator cannot show.** It runs the code, but it never throttles and it charges nothing. So the limits and the prices come from the AWS documentation, each with its link, beside what the emulator did when it was pushed.
4. **Other carriers.** Redpanda, Apache Pulsar, Google Cloud Pub/Sub, Azure Event Hubs and Amazon MSK, in words: what each calls the stream, the unit of order and a message's place.

This folder is self-contained, like a milestone folder. Nothing in it imports from `src/`. Kinesis and DynamoDB come from an emulator, Floci, in the container `marigold-s3`. No AWS account is needed, and nothing costs money.

## Do it, step by step

There are no notebooks in this folder: milestones 1 to 7 teach the ideas, and this page puts them on Kinesis. You read the page in the browser, and you run the same drills from this folder.

> 1. Check your tools (2 minutes) · 2. Get the project ready (once) · 3. Start the containers (about 1 minute) · 4. Play the drills · 5. Run the tests · 6. Open the page · 7. Stop everything · 8. Next

### Step 1. Check your tools

You need uv, Docker, and Java 17 for the Spark run, the same as milestone 5.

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
**If it goes wrong:** a "command not found" means the tool is missing. The root README's [Set up](../README.md#set-up) has uv, and [milestone 2's Set up](../src/milestone_2_kafka/#set-up) installs Docker step by step.
**Next:** get the project's packages.

### Step 2. Get the project ready, once

This makes the project's virtual environment, with boto3 for Kinesis and DynamoDB. Nothing is installed outside the project.

From the project folder:
```sh
uv sync
```
**Wait until:** the prompt comes back. Under a second once it has run before; the first time it downloads the packages, which takes longer.
**You should see:**
```
Resolved 75 packages in 2ms
Audited 72 packages in 0.05ms
```
**If it goes wrong:** run it from the project folder, the one with `pyproject.toml`, not from `kinesis_swap`.
**Next:** start the containers.

### Step 3. Start the containers

The drills need the store, the schema registry and the emulator, so they come up first.

From the project folder:
```sh
docker compose --profile m5 up -d
docker compose ps
```
**Wait until:** every container shows `Up ... (healthy)`; Grafana, `marigold-dashboard`, has no health check, so `Up` is enough. The first time, Docker downloads the images: that can take several minutes. After that, about one minute.
**You should see:**
```
NAME                  STATUS
marigold-dashboard    Up 3 minutes
marigold-kafka-1      Up 3 minutes (healthy)
marigold-kafka-2      Up 3 minutes (healthy)
marigold-s3           Up 3 minutes (healthy)
marigold-schemas      Up 3 minutes (healthy)
marigold-store        Up 3 minutes (healthy)
...
```
`marigold-s3` is Floci, the emulator: Kinesis, DynamoDB and S3. `marigold-store` is Postgres, `marigold-schemas` the schema registry, and the Kafka brokers hold the Kafka side. The board is at http://localhost:3050 (no login).
**If it goes wrong:** a port already in use means another program holds it: the root README's [Set up](../README.md#set-up) lists every port.
**Next:** play the drills on Kinesis.

### Step 4. Play the drills

Each drill is one you already ran on Kafka in milestone 3; here you see what changes when the carrier is Kinesis.

From this folder, `kinesis_swap`:
```sh
uv run python -m marigold_pipeline play
uv run python -m marigold_pipeline play --drill split-a-shard
```
**Wait until:** the run prints what was sent, counted, seen again and set aside, and holds the dashboard against the answer key. A few seconds each: it runs on the stream's own clock.
**If it goes wrong:** a connection error means the containers are not up: go back to step 3.
**Next:** the other drills, the lease table, the real-time readers and the Spark and Flink runs are all in [Every command, for later](#every-command-for-later). Then run the tests.

### Step 5. Run the tests

The tests prove the pipeline on Kinesis keeps each wallet in order and counts each transaction once.

From this folder, `kinesis_swap`:
```sh
uv run pytest
```
**Wait until:** the last line, about fifteen seconds.
**You should see**, as the last line:
```
25 passed
```
**If it goes wrong:** "skipped" means the emulator or Postgres is down, and the line says what to start: go back to step 3. The two engine tests are slow, so a plain run leaves them out. Run them with:

```bash
uv run pytest -m engines
```

They need what `engines spark` and `engines flink` need: Java 17 for Spark, and `docker compose --profile m6 up -d` for Flink (see [Every command, for later](#every-command-for-later)). The Avro test also needs the schema registry. Each test makes its own space, `k_t_` and ten letters, and removes it at the end.
**Next:** open the page.

### Step 6. Open the page

[The comparison page](https://vijaysngrajput.github.io/Live_Transactions/kinesis_swap/kafka_and_kinesis.html). Look at part 1: every drill on Kafka and on Kinesis, side by side, and the split drill that only Kinesis has. If you want to measure the numbers again, `measure` in [Every command, for later](#every-command-for-later) takes about a minute.

**Next:** stop everything.

### Step 7. Stop everything

From the project folder:
```sh
docker compose --profile m5 stop   # keeps everything for next time
docker compose --profile m5 down   # or: removes the containers; the next run makes what it needs again
```
If you started Flink with `--profile m6`, stop that profile too.

**Next:** the last step.

### Step 8. Next

This is the last stop. Go back to [the interview spine](../README.md#the-interview-spine) in the project's README: this page answers its last question, *Kafka or Kinesis, and why?*

## Real, and emulated

| Part | Here |
|---|---|
| Kinesis Data Streams, and DynamoDB for the lease table | **Emulated**, by Floci `floci/floci:2.5.0`. It keeps one wallet in one shard and in order, and splits shards. It does not throttle, so no limit per shard is measured here |
| The Kinesis Client Library | **Not used.** It is a Java library. The lease table is our own, made the way the library makes its table: one row per shard, a checkpoint written only by the lease's owner |
| Postgres, the schema registry, Spark and Flink | Real, as in milestones 3 to 6 |

## Versions

| Part | Version |
|---|---|
| Emulator | `floci/floci:2.5.0` |
| Python client | boto3, from the project's `pyproject.toml` |
| Flink connector | `flink-sql-connector-aws-kinesis-streams` 6.0.1-2.0, from Maven Central. Declared for Flink 2.0.x; it runs here on Flink 2.3.0 |
| Spark connector | `spark-streaming-sql-kinesis-connector_2.13` 2.1.0-SNAPSHOT, built from `awslabs/spark-sql-kinesis-connector` at commit `3383b8d`. There is no released jar for Spark 4 |
| Documentation | Read on 2026-11-30. Each row of the page carries its link |

## Every command, for later

From the project folder, start Postgres, the schema registry and the emulator:

```bash
docker compose --profile m5 up -d   # about 1 minute; several the first time, while Docker downloads the images
```

Then, from this folder:

```bash
cd kinesis_swap   # every command below runs from here
```

**On the stream's own clock.** The whole stream in a few seconds, the same numbers every time:

```bash
uv run python -m marigold_pipeline play                                                # the whole stream, no drill
uv run python -m marigold_pipeline play --drill crash-the-reader                       # the reader crashes three times
uv run python -m marigold_pipeline play --drill crash-the-reader --guarantee at-least-once   # the same, with the id check off
uv run python -m marigold_pipeline play --drill a-reader-joins                         # a second reader joins and steals a lease
uv run python -m marigold_pipeline play --drill a-broken-message --replay-fixed        # one broken message, set aside and put back
uv run python -m marigold_pipeline play --drill stop-the-reader                        # the readers stop for ten seconds
uv run python -m marigold_pipeline play --drill split-a-shard                          # a shard is split while it is read
uv run python -m marigold_pipeline play --drill split-a-shard --children-first         # the same, its children read at once
```

Each run prints what was sent, counted, seen again and set aside, and then holds the dashboard against the answer key. `--guarantee at-least-once` turns the id check off: the same drill then counts some transactions twice, on Kinesis as on Kafka. `split-a-shard` is the one drill only Kinesis has: at 12:20 the busiest shard is split in two while it is read. The reader finishes the parent, then reads the two children, so each wallet is still counted in order. `--children-first` reads the children at once, to show the order break.

**Look inside.** The lease table (which reader holds which shard, and its checkpoint) and the dead-letter stream:

```bash
uv run python -m marigold_pipeline leases    # which reader holds which shard, and its checkpoint
uv run python -m marigold_pipeline dlq       # the messages set aside
uv run python -m marigold_pipeline compare   # the dashboard against the answer key
```

**As real programs, on your computer's clock.** Use three or four terminals:

```bash
uv run python -m marigold_pipeline read --name reader-1   # terminal 1: runs until Ctrl+C
uv run python -m marigold_pipeline read --name reader-2   # terminal 2: runs until Ctrl+C
uv run python -m marigold_pipeline send --speed 60        # terminal 3: sends the stream
```

The second reader steals a lease from the first. Stop one with Ctrl+C: it gives its leases back, and the other takes them. Kill one hard, and the other takes its leases when they expire.

**Measure everything for the page.** About a minute. It plays every drill, stops the store for twenty seconds on real time, and puts as much as it can into one shard of the emulator:

```bash
uv run python -m marigold_pipeline measure   # about a minute
```

It writes `results.json`. The page reads its numbers from there and from `scorecard/scorecard.json`; no number on the page is typed by hand.

**Milestones 5 and 6 on Kinesis.** The Spark job and the Flink job, with only their source swapped, read the fixed stream in Avro from a stream of three shards that is never split, and are held against the answer key. First get the two connector jars (once; they are big, and git ignores `jars/`):

```bash
./download_jars.sh   # once: the two connector jars
uv run python -m marigold_pipeline engines spark    # about 5 minutes. Stops ClickHouse and Grafana while it runs, and starts them again
uv run python -m marigold_pipeline engines flink    # about 3.5 minutes. Needs: docker compose --profile m6 up -d
```

Spark runs on your computer and reads the stream `transactions.k_spark`. Flink runs in its cluster, which sees this folder at `/opt/kinesis_swap` (read-only), and reads `transactions.k_flink`. Each writes its numbers into `results.json`, under `engines`, with what was swapped and what could not carry over. Neither is run on a split stream: on this emulator both go wrong there (`docs/spike_emulator.md`, rows 8b and 9c).

Every run uses the space `k_pages`: the streams `transactions.k_pages` and `transactions.k_pages.dlq`, the lease table `dashboard.k_pages` and the Postgres schema `k_pages`. Give `--space <name>` to use another.

**The tests.** From this folder; step 5 says what to expect:

```bash
uv run pytest                # every test but the two slow engine tests
uv run pytest -m engines     # the two engine tests: they need what engines spark and engines flink need
```

## How the page is made

```bash
uv run python -m marigold_pipeline page           # writes the page's data block
uv run python -m marigold_pipeline page --check   # fails if the page is out of date
```

`marigold_pipeline/page_data.py` writes it from `results.json` (the runs here), `scorecard/scorecard.json` (the same drills on Kafka) and `marigold_pipeline/facts.py` (the documentation, with links and the day each page was read). `tests/test_page.py` fails when the page and those files disagree, and when a new word is missing from the [glossary](../GLOSSARY.md).
