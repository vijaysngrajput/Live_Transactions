# LLD: Milestone 4, the message changes shape

**Status:** Final; built
**Satisfies:** [HLD](HLD.md)

> **What this document is.** A low-level design (LLD) gives the exact files, schemas, settings and steps. Read it after the [HLD](HLD.md).

## 1. Files

```
src/milestone_4_schemas/
  marigold_pipeline/
    config.py        Kafka, the store, the registry; a space
    schemas.py       the three versions of the Avro schema, and the data contract
    registry.py      register a version, ask if a change is compatible, forget a subject
    kafka_tools.py   topics, lag, the dead-letter queue (as milestone 3)
    sender.py        script 1: Avro with a registered schema; a release
    store.py         as milestone 3: count once
    reader.py        script 2: the schema by its id, the contract, retry, set aside, count once
    replay.py        put a fixed message back (as milestone 3, in Avro)
    pipeline.py      one run of the stream, with the app's releases and a drill
    scripts.py       the sender and readers as real programs
    measure.py       the scorecard's measurements
    flow_data.py     the numbers of the flow and recap pages
    __main__.py      the commands
  notebooks/         six notebooks
  tests/
  docs/
```

## 2. The containers

Milestone 3's four, and `marigold-schemas`: `confluentinc/cp-schema-registry:8.4.1` on port 8091, compatibility `backward`, its versions kept in a Kafka topic. Start everything with `docker compose --profile m4 up -d`.

## 3. A space

As before, plus a subject: `transactions.<space>-value`. A reset deletes the topic, the dead-letter queue, the group, the schema and the subject.

## 4. The schemas (`schemas.py`)

| Version | Fields | Released |
|---|---|---|
| v1 | `transaction_id`, `wallet_id`, `kind`, `amount`, `merchant_id`, `merchant_category`, `event_time`, `sent_time`: all strings | At the start |
| v2 | v1, and `channel`: string, default `"unknown"` | 12:30. Backward compatible: accepted |
| v3 | v2 with `amount` removed and `amount_cents`: long, no default | 12:35. Not backward compatible: refused |

## 5. The data contract (`schemas.py`)

| Field | Rule |
|---|---|
| `transaction_id`, `wallet_id`, `event_time`, `sent_time` | Not empty |
| `kind` | `top_up`, `payment` or `refund` |
| `amount` | Matches `^\d+\.\d{2}$` and is above zero: dollars, with exactly two places |
| `merchant_category` | Not empty for a payment |

A broken rule is a dead-letter reason: `contract: amount must be dollars with two places, such as 18.40`.

## 6. The sender (`sender.py`)

`Sender.release(version)` registers that version under the subject. If the registry refuses it (`registry.register` raises `ReleaseRefused`), the release returns `False`, the version is noted in `sender.refused`, and the sender keeps the version it had. Messages are written with `AvroSerializer`, `auto.register.schemas` off: only a release registers.

## 7. The reader (`reader.py`)

For every message: read the schema id from its header and decode with `AvroDeserializer`. A message with no header or an unknown id: `no known schema`. If the decode fails while the registry does not answer, the reader raises `RegistryDown` and stops: it never sets a message aside because the registry could not be asked. Then the contract. Then milestone 3: count once, retry the store, commit every 50.

## 8. The drills

| Drill | What happens | Wanted |
|---|---|---|
| The two releases (`--releases`) | v2 at 12:30. At 12:35 the app tries v3 | v2 accepted, v3 refused, lost 0 |
| Cents in `amount` (`--releases --cents`) | From 12:35 `amount` holds cents | Every such message set aside. After the fix is sent again: lost 0, wrong amounts 0 |
| A broken message | Cut off, so it has no schema header | `no known schema`, set aside |
| The crash drill and the store drill | As milestone 3 | Counted twice 0 |

## 9. Tests

| File | Proves |
|---|---|
| `test_schemas.py` | v2 is compatible, v3 is not; the contract's rules |
| `test_reader.py` | No schema and against the contract go to the dead-letter queue; an old reader reads a new message; a good message is never set aside while the registry is down |
| `test_drills.py` | The store stopped for twenty seconds on real time: lost 0, counted twice 0 |
| `test_pipeline.py` | Planted cases 8 and 9, the fault and the fix |
| `test_flow_page.py`, `test_notebook_parity.py`, `test_words.py` | The pages, the notebooks and the words |

## 10. What is still wrong

We add up by the minute a message arrives. A phone that was offline sends four minutes late, and its money lands in the wrong minute. And everything the readers remember lives in Postgres, one call per transaction. Milestone 5.
