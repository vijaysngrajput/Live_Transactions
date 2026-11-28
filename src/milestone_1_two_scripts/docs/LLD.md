# LLD: Milestone 1, Two scripts, and what they lose

**Status:** Final; built
**Fits inside:** [HLD](HLD.md)

> **What this document is.** A low-level design (LLD) gives the exact detail of each part named in the [HLD](HLD.md): the files, the message, the tables, the reader's two lines, the commands, the drills and the tests. Keep it open beside the notebooks and the code. Section 11 says which notebook and which file build each part.

## 1. Files

Everything is inside `src/milestone_1_two_scripts/`. Nothing imports from another milestone.

```
docs/                     BRD.md, HLD.md, LLD.md
notebooks/                the lab: eight notebooks, run in order
  lab_helpers.py          small helpers the notebooks share
  results/                what the notebooks save
marigold_pipeline/        production code
  config.py               the folder for the three files, and the port
  store.py                the store: two tables in SQLite, and `count`
  log_file.py             the events file and the place file
  reader.py               the reader: DirectReader and FileReader
  direct.py               the direct link between two programs
  scripts.py              the sender and the reader as two real programs
  pipeline.py             plays the stream through them on the stream's own clock
  measure.py              measures fresh, fast, cost and effort for the scorecard
  flow_data.py            builds the numbers shown on the flow page and the recap page
  __main__.py             the command line
tests/                    one test file per code file
milestone_1_flow.html     the whole pipeline, running
milestone_1_recap.html    the closing page
```

Given, and shared by every milestone, at the project root: [`generator/`](../../../generator/), [`answer_key/`](../../../answer_key/), [`compare/`](../../../compare/), [`drills/`](../../../drills/), [`scorecard/`](../../../scorecard/).

What a run makes is in `data/m1/` in the project. Delete it any time.

| File | Holds |
|---|---|
| `data/m1/events.log` | The events file: one line per message |
| `data/m1/reader.place` | The reader's place: one number |
| `data/m1/dashboard.db` | The store: the two tables |

## 2. The message

The phone sends one message per transaction. It is one line of JSON with eight fields. Every value is text.

```json
{"transaction_id": "W031-0002", "wallet_id": "W031", "kind": "payment", "amount": "4.80", "merchant_id": "M06", "merchant_category": "cafe", "event_time": "2026-11-27T12:14:40.000", "sent_time": "2026-11-27T12:18:21.300"}
```

| Field | Example | Meaning |
|---|---|---|
| `transaction_id` | `W031-0002` | Made by the phone: the wallet, and the phone's own running number |
| `wallet_id` | `W031` | The customer's wallet |
| `kind` | `payment` | `top_up`, `payment` or `refund` |
| `amount` | `4.80` | Dollars and cents, as text. Always above zero. The kind says which way the money moves |
| `merchant_id` | `M06` | Where it was paid. Empty for a top-up |
| `merchant_category` | `cafe` | `cafe`, `groceries`, `pharmacy`, `restaurant` or `transport`. Empty for a top-up |
| `event_time` | `2026-11-27T12:14:40.000` | When it happened, on the phone's clock |
| `sent_time` | `2026-11-27T12:18:21.300` | When the phone managed to send it |

The example is real. This phone had no signal for four minutes: it paid at 12:14 and sent at 12:18.

The whole stream is described in the [data proposal](../../../docs/source_data_proposal.md).

## 3. The store (`store.py`)

```mermaid
erDiagram
    MESSAGE ||--o| money_per_minute : "a payment adds to one row"
    MESSAGE ||--|| wallet_balance : "every transaction changes one row"
    money_per_minute {
        TEXT minute "2026-11-27T12:07"
        TEXT merchant_category
        INTEGER payments
        INTEGER amount_cents
    }
    wallet_balance {
        TEXT wallet_id
        INTEGER balance_cents
        INTEGER transactions
    }
```

| Table | Key | Filled by |
|---|---|---|
| `money_per_minute` | `minute`, `merchant_category` | Payments only |
| `wallet_balance` | `wallet_id` | Every transaction |

These two tables are the contract with the dashboard. Every milestone fills the same two, with the same columns.

`count(event)` adds one transaction:

```sql
BEGIN;
-- only for a payment
INSERT INTO money_per_minute (minute, merchant_category, payments, amount_cents)
VALUES (?, ?, 1, ?)
ON CONFLICT (minute, merchant_category)
DO UPDATE SET payments = payments + 1, amount_cents = amount_cents + excluded.amount_cents;
-- for every transaction
INSERT INTO wallet_balance (wallet_id, balance_cents, transactions)
VALUES (?, ?, 1)
ON CONFLICT (wallet_id)
DO UPDATE SET balance_cents = balance_cents + excluded.balance_cents, transactions = transactions + 1;
COMMIT;
```

Three rules:

| Rule | In the code |
|---|---|
| Money is whole cents | `to_cents("4.80")` is `480`. No floats |
| A payment takes from the wallet. A top-up and a refund add to it | `change = -cents if kind == "payment" else cents` |
| The minute is the minute the message reached us | `minute = event["sent_time"][:16]` |

`count` only ever adds. It does not ask "have I counted this transaction before?". Call it twice with the same message, and the message is counted twice.

## 4. The events file and the place (`log_file.py`)

| Function | Does |
|---|---|
| `append(events_file, line)` | Adds one line at the end |
| `read_from(events_file, place)` | Gives every whole line after `place`. With each line comes the place just after it |
| `read_place(place_file)` | The saved place. No file means 0 |
| `save_place(place_file, place)` | Writes the place to a new file, then swaps it in. A crash never leaves half a number |
| `lines_waiting(events_file, place)` | How many lines are after `place`: how far behind a reader is |

The place is a number of bytes from the start of the file. The first message is 215 bytes long, with its line end. So after reading it, the place is 215.

A line that does not end with a line end is still being written. `read_from` stops before it.

## 5. The reader (`reader.py`)

`DirectReader.receive(line)` counts the message it is handed. It has no file and no place.

`FileReader.read_new()` reads every new line of the events file. Its loop is the centre of this milestone:

```python
for line, next_place in log_file.read_from(self.paths.events_file, self.place):
    event = json.loads(line)
    if self.save_place == "before":
        self._save(next_place)        # 1. save the place
        self.between(event)           #    a crash here loses the transaction
        self._count(event)            # 2. count
    else:
        self._count(event)            # 1. count
        self.between(event)           #    a crash here counts the transaction twice
        self._save(next_place)        # 2. save the place
```

| `save_place` | What the reader does | What a crash between the two lines costs |
|---|---|---|
| `after` | Counts, then saves the place | The transaction is counted twice: at-least-once |
| `before` | Saves the place, then counts | The transaction is lost: at-most-once |
| `never` | Keeps the place in memory only | A restart reads the file from the top, and counts everything again |

`between` does nothing in normal use. A drill gives the reader a `between` that raises `ReaderCrashed` at a chosen transaction. The real program stops with `os._exit`, as a power cut would: no file is closed tidily.

## 6. The two real programs (`scripts.py`, `direct.py`)

From this milestone's folder, in two terminals:

```sh
uv run python -m marigold_pipeline read --from file
uv run python -m marigold_pipeline send --to file --speed 60
```

| Program | Options |
|---|---|
| `read --from direct` | Listens on port 8046. To use another: `--port`, or `MARIGOLD_PORT` |
| `read --from file` | `--save-place after`, `before` or `never`. `--crash-at W106-0007` stops it between the two lines at that transaction. `--stop-when-idle 2` ends it after two seconds with nothing new. It looks for new lines every 0.05 seconds |
| `send --to direct` or `file` | `--speed 60` plays one minute of the stream each second. `--from 12:14 --until 12:19` plays a part. `--rate 2000 --seconds 4` sends load |

The direct link is a network connection on your own computer. For every message the sender connects, sends one line, and waits for `ok`. If the reader is not listening, the connection is refused, and the sender prints `nobody is listening: lost W047-0010`.

## 7. One run on the stream's own clock (`pipeline.py`)

`play(pipeline, save_place, drill)` is one loop over the 1,561 messages, in the order they were sent. Nothing sleeps. For each message it:

1. reads the message's `sent_time`: that is "now"
2. asks the drill if the reader is running now, and stops or starts it
3. hands the message to the reader (`direct`), or adds it to the events file and lets the reader read what is new (`file`)

At the end it runs the compare script. A whole run takes under a second, and gives the same tables every time.

```sh
uv run python -m marigold_pipeline play --pipeline direct --drill stop-the-reader
```

## 8. The drills

A drill is one command. It lives in the shared [`drills/`](../../../drills/) folder.

| Drill | Command | What it does | What it must show |
|---|---|---|---|
| Stop the reader, nothing between | `uv run python -m drills.stop_the_reader --milestone 1 --pipeline direct` | The reader is down from 12:20:00 to 12:20:10 | lost 4 |
| Stop the reader, with the file | `... --pipeline file` | The same ten seconds | lost 0, counted twice 0 |
| Crash the reader, count first | `uv run python -m drills.crash_the_reader --milestone 1 --save-place after` | Three crashes between the two lines | counted twice 3 |
| Crash the reader, place first | `... --save-place before` | The same three crashes | lost 3 |

The four messages of the ten seconds:

| `transaction_id` | Kind | Amount | Sent at |
|---|---|---|---|
| `W047-0010` | payment, cafe | $2.52 | 12:20:03.285 |
| `W092-0014` | payment, cafe | $5.63 | 12:20:03.366 |
| `W037-0001` | top-up | $50.00 | 12:20:05.503 |
| `W002-0017` | payment, pharmacy | $27.06 | 12:20:07.785 |

The three crashes. Each is the first message of its kind sent after a chosen moment.

| `transaction_id` | Kind | Amount | Sent at | Counted twice | Lost |
|---|---|---|---|---|---|
| `W098-0001` | top-up | $60.00 | 11:47:05.855 | Wallet `W098`: $61.62, not $1.62 | -$58.38 |
| `W106-0007` | payment, pharmacy | $19.78 | 12:20:32.565 | Wallet `W106`: **-$4.96**, not $14.82. Minute 12:20 pharmacy: 7 payments, not 6 | $34.60 |
| `W024-0011` | refund, groceries | $8.21 | 12:41:17.391 | Wallet `W024`: $12.68, not $4.47 | -$3.74 |

Two more measurements use the real programs and your computer's clock:

| Measurement | Command | How |
|---|---|---|
| Fresh | `uv run python -m drills.freshness --milestone 1` | Plays 12:14 to 12:19 at real speed: five minutes. For each transaction: the moment the reader had counted it, less its `event_time` |
| Fast | `uv run python -m drills.load --milestone 1` | A steady rate for four seconds, then twice as fast. "Behind" is more than a quarter of a second of work unread when the sender stops |

## 9. The compare script

It is given, in [`compare/`](../../../compare/). It reads only the two tables.

```sh
uv run python -m marigold_pipeline compare
```

| Count | How it is counted |
|---|---|
| **Lost** | Wallet by wallet: the wallet has fewer transactions than the answer key |
| **Counted twice** | Wallet by wallet: the wallet has more |
| **Wrong minute** | Minute by minute: a payment missing from one minute, and an extra payment in another |

On every run of this milestone, **wrong minute is 5**. They are the payments of two phones that had no signal:

| `transaction_id` | Happened at | Reached us at | Amount |
|---|---|---|---|
| `W031-0002` | 12:14:40 | 12:18:21 | $4.80, cafe |
| `W031-0003` | 12:15:55 | 12:18:21 | $23.15, groceries |
| `W031-0004` | 12:17:05 | 12:18:21 | $2.90, transport |
| `W077-0002` | 11:53:20 | 12:33:20 | $31.00, restaurant |
| `W077-0003` | 12:01:45 | 12:33:20 | $12.60, pharmacy |

The reader files each one under the minute it reached us. This milestone does not fix that. Milestone 5 does.

## 10. Tests

| Test file | What it proves |
|---|---|
| `test_store.py` | Cents with no float. A payment changes both tables. The same message twice is counted twice |
| `test_log_file.py` | Lines come back in order. Reading takes nothing away. A half-written line waits. The place starts at 0 |
| `test_reader.py` | A restart carries on from the saved place. With no saved place, everything is counted again. Count-then-save doubles on a crash. Save-then-count loses |
| `test_pipeline.py` | **Every planted case has two tests.** Case 1: with nothing between, 4 are lost; with the file, 0. Case 2: count-then-save doubles 3; moving the line loses 3. The wrong tables equal `answer_key/planted_cases.json`, cell by cell |
| `test_scripts.py` | The same with two real programs: a real process, a real crash between the two lines, a real refused connection |
| `test_drills.py` | Each drill command prints its numbers |
| `test_measure.py` | The measurements run, and the count of our own code is what the scorecard says |
| `test_notebook_parity.py` | Eight notebooks, run with no error. The answer worked out by hand equals the answer key |
| `test_words.py` | Every word means the same on the pages, in the README and in the glossary |
| `test_flow_page.py` | The flow page plays the real 1,561 messages. What it adds up equals what the real run wrote to the store, wallet by wallet and minute by minute. Every number on the recap page comes from the code |

## 11. Where each part is built

| Notebook | Teaches | Design sections | Code |
|---|---|---|---|
| `01_one_payment_one_event` | Event, stream | BRD 1 to 4; LLD 2 | `generator/` |
| `02_add_it_up_at_the_end` | Batch and streaming | BRD 5; LLD 3 | `store.py` |
| `03_two_scripts` | Producer, consumer | HLD 2; LLD 3, 5 | `reader.py`, `store.py` |
| `04_stop_the_reader` | Long-running process | HLD 2; LLD 6, 8 | `direct.py`, `scripts.py` |
| `05_a_file_between_them` | Buffer, log | HLD 3; LLD 4 | `log_file.py` |
| `06_remember_the_place` | Offset | HLD 4; LLD 4, 5 | `reader.py` |
| `07_the_crash_between_two_lines` | At-least-once, at-most-once | HLD 4; LLD 5, 8 | `reader.py`, `drills/` |
| `08_the_production_version` | The same logic as a tested program. The scorecard | HLD 7; LLD 7, 10 | `pipeline.py`, `tests/` |

## 12. What is still wrong

| What we have | What is missing |
|---|---|
| A file that keeps every message | A second copy. One file on one disk dies with the disk |
| One reader that remembers its place | A second reader. Two readers of this file would both count every line |
| A reader that loses nothing | A reader that counts nothing twice |
| A number for every minute | The right minute for a phone that was offline |

**One file on one disk, one reader. A second team cannot read it. It cannot be made faster. If the disk dies, the events die.** Milestone 2 replaces the file with Kafka.
