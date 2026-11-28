# The transaction generator

This folder is **the phones**: every customer of Marigold Pay, for one Friday lunchtime. It is given, ready-made. It is the outside world. No pipeline code lives here, and every milestone uses the same one.

It plays a **fixed, seeded stream**: the same 1,561 messages in the same order, every time, on every computer.

## Look at the stream

From any folder of the project:

```sh
uv run python -m generator describe               # the stream in numbers
uv run python -m generator show --minute 12:20    # the messages sent in one minute
uv run python -m generator show --wallet W031     # the messages of one wallet
uv run python -m generator play --speed 60        # print the stream as it is sent, 60 times faster
uv run python -m generator key --check            # are the answer key files up to date?
```

## Three ways to play it

| Function in `play.py` | For |
|---|---|
| `in_order()` | A run that must give the same numbers every time. Every message at once, in the order it was sent |
| `at_speed(speed)` | Real speed, or faster. `speed=1` takes 90 minutes. `speed=60` takes 90 seconds |
| `at_rate(per_second, seconds)` | Load. The stream is repeated with new ids, at a steady rate |

## Two lists, kept apart

```mermaid
flowchart LR
    S["seed 20261127"] --> G["generate.py<br/>113 random wallets"]
    P["planted.py<br/>7 hand-chosen wallets"] --> G
    G --> T[("what really happened<br/>1,561 transactions<br/>the truth")]
    T --> M["what the phones send<br/>one message each,<br/>in the order they are sent"]
    T --> K["truth.py<br/>the answer key"]
    M --> PIPE["your pipeline"]
    K --> F["answer_key/*.json"]
```

A transaction has the moment it **really happened**. No pipeline ever sees that. A pipeline sees the message: `event_time`, which is what the phone's clock said, and `sent_time`, which is when the phone managed to send it. The answer key is worked out from what really happened, by code that shares nothing with any pipeline.

| File | Holds |
|---|---|
| `catalog.py` | The day, the wallets, the merchants, the alert rule |
| `planted.py` | The seven hand-chosen wallets, and the moments of milestone 1's drills |
| `generate.py` | Builds the stream |
| `truth.py` | The answer key, from what really happened |
| `cases.py` | The sixteen planted cases, and four things that look wrong and are not |
| `key_files.py` | Writes `answer_key/answer_key.json` and `answer_key/planted_cases.json` |
| `play.py` | Plays the stream |
| `business_page.py` | Builds the data of the business page |

The design of the stream is in the [data proposal](../docs/source_data_proposal.md).

## Run its tests

```sh
cd generator && uv run pytest
```
