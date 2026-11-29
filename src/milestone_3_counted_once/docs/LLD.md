# LLD: Milestone 3, every transaction counted once

**Status:** Final; built
**Satisfies:** [HLD](HLD.md)

> **What this document is.** A low-level design (LLD) gives the exact files, tables, settings and steps. Read it after the [HLD](HLD.md).

## 1. Files

```
src/milestone_3_counted_once/
  marigold_pipeline/
    config.py        where Kafka and the store are; a space; the retry settings
    kafka_tools.py   make a space's two topics; lag; read the dead-letter queue
    sender.py        script 1: the idempotent producer
    store.py         the three tables; count once, in one store transaction
    reader.py        script 2: retry, set aside, count once; three guarantees for the lab
    replay.py        put a fixed message back from the dead-letter queue
    pipeline.py      one run of the stream, with a drill, held against the answer key
    scripts.py       the sender and readers as real programs, for the drills on real time
    measure.py       fresh, fast, cost and effort for the scorecard
    flow_data.py     the numbers of the flow and recap pages, from real runs
    __main__.py      the commands
  notebooks/         the lab: eight notebooks
  tests/
  docs/              BRD, HLD, this LLD
```

Given, and shared by every milestone, at the project root: `docker-compose.yml`, `dashboard/`, `generator/`, `answer_key/`, `compare/`, `drills/`, `scorecard/`.

## 2. A space

As in milestone 2: a space is one named run, with its own topics, group and schema. Your own run is `m3`, the lab is `m3_lab`, and every test makes its own. A space now has two topics:

| Topic | Holds |
|---|---|
| `transactions.<space>` | Every message from the phones. 3 partitions, 2 copies, kept for ever |
| `transactions.<space>.dlq` | Messages set aside, as they arrived, with four headers. 1 partition, 2 copies |

## 3. The store (`store.py`)

The two tables of milestone 2 are unchanged. One table is added:

```sql
CREATE TABLE "<schema>".counted (
    transaction_id TEXT PRIMARY KEY,
    counted_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

`Store.count(event) -> bool` runs one Postgres transaction:

1. `INSERT INTO counted (transaction_id) VALUES (%s) ON CONFLICT DO NOTHING`
2. If no row was inserted, the id was counted before: roll back, return `False`.
3. Otherwise add to `money_per_minute` and `wallet_balance` as in milestone 2, commit, return `True`.

Both tables and the id change together, or none of them does.

`Store(..., once=False)` keeps milestone 2's behaviour, for the lab's side-by-side runs.

## 4. The reader (`reader.py`)

For every message:

```
try to read it            -> cannot be read: set it aside (5), go on
count it, once            -> the store does not answer: retry (6)
every 50 messages: commit the offset to Kafka
```

The `guarantee` setting, for notebook 1 and the drills:

| `guarantee` | Order |
|---|---|
| `at-most-once` | Commit the offset, then count. Store with `once=False` |
| `at-least-once` | Count, then commit every 50. Store with `once=False`. Milestone 2 |
| `exactly-once` (the default) | Count with the id, in one store transaction. Commit every 50 |

## 5. Setting a message aside

A message can never be counted when:

| Reason | Test |
|---|---|
| `not valid JSON` | `json.loads` fails |
| `missing field: <name>` | One of `transaction_id`, `wallet_id`, `kind`, `amount`, `sent_time` is missing |
| `bad amount` | `amount` is not a number of the form `18.40` |
| `unknown kind` | `kind` is not `top_up`, `payment` or `refund` |

The reader then produces the message, value unchanged, key unchanged, to `transactions.<space>.dlq` with headers `reason`, `partition`, `offset`, `set_aside_at`. It waits for the broker's answer before it moves on, so a message is never set aside and lost at once.

## 6. Retrying the store

Only `psycopg.OperationalError` and `psycopg.InterfaceError` are retried: the store did not answer, or the connection broke.

| Setting | Value |
|---|---|
| First wait | 0.2 s |
| Each next wait | twice the last, plus up to 10 % at random |
| Longest wait | 5 s |
| Give up after | 60 s in all. The reader stops with `StoreDown` and the reason |

Before each try the reader opens a new connection. A try that half worked was rolled back by Postgres, and the id makes the next try safe.

## 7. The sender (`sender.py`)

As in milestone 2, with `enable.idempotence: true` (which also sets `acks: all`). The key is still the wallet.

## 8. Replay (`replay.py`)

```
uv run python -m marigold_pipeline replay --list           # what is in the dead-letter queue, and why
uv run python -m marigold_pipeline replay --fix FILE.json  # send a fixed message to the main topic
```

A fixed message is sent with its wallet as the key. The dead-letter queue is not emptied: it is the record of what went wrong.

## 9. The Kafka transaction (notebook 7 only)

A small job reads `transactions.<space>`, adds up money per minute, and writes the totals to `minute_totals.<space>`. In one Kafka transaction it writes the totals and its own offsets (`send_offsets_to_transaction`). A reader with `isolation.level: read_committed` sees each total once, even when the job is killed in the middle. The notebook measures messages a second with and without the transaction.

## 10. The drills

| Drill | Command | What happens | Wanted |
|---|---|---|---|
| Crash the reader | `uv run python -m drills.crash_the_reader --milestone 3` | Three crashes, between count and commit | Lost 0, counted twice 0 |
| A reader joins | `... play --drill a-reader-joins` | A rebalance in the middle | Counted twice 0 |
| A broken message | `... play --drill a-broken-message` | One cut-off message at 12:27 | Never counted 0. One message in the dead-letter queue |
| Stop the store | `uv run python -m drills.stop_the_store --milestone 3` | Postgres stopped for 20 s, on real time | Lost 0, counted twice 0, no restart by hand |
| The three guarantees | `... play --drill crash-the-reader --guarantee at-most-once` (and the other two) | The same crash drill, three ways | Lost 3, 0, 0. Counted twice 0, 62, 0 |

## 11. Tests

| File | What it proves |
|---|---|
| `test_store.py` | The same id twice changes nothing. Both tables and the id change together |
| `test_reader.py` | A broken message goes to the dead-letter queue and the next one is counted. The store is retried, then given up |
| `test_pipeline.py` | Each planted case of this milestone, against the answer key |
| `test_replay.py` | A fixed message is counted once, and twice sent is still once |
| `test_drills.py` | The drills on real time give the wanted numbers |
| `test_flow_page.py` | The pages hold exactly what the runs produce |

## 12. What is still wrong

The app team adds a field and renames another. Our reader breaks, or worse, reads empty values and carries on. Milestone 4.
