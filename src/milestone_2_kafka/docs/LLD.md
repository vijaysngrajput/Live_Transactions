# LLD: Milestone 2, Kafka: one log, many readers

**Status:** Final; built
**Fits inside:** [HLD](HLD.md)

> **What this document is.** A low-level design (LLD) gives the exact detail of each part named in the [HLD](HLD.md): the containers, the topic, the settings of the sender and the reader, the tables, the commands, the drills and the tests. Keep it open beside the notebooks and the code. Section 12 says which notebook and which file build each part.

## 1. Files

Everything is inside `src/milestone_2_kafka/`. Nothing imports from another milestone.

```
docs/                     BRD.md, HLD.md, LLD.md
notebooks/                the lab: eight notebooks, run in order
marigold_pipeline/        production code
  config.py               where Kafka and the store are, and what a "space" is
  store.py                the store: two tables in Postgres, and `count`
  kafka_tools.py          make a topic, delete it, measure lag
  sender.py               script 1: sends each message to the topic
  reader.py               script 2: reads partitions, counts, commits
  scripts.py              the sender and the readers as real programs
  pipeline.py             plays the stream through them, with a drill
  measure.py              measures fresh, fast, cost and effort, and two drills on real time
  flow_data.py            builds the numbers shown on the flow page and the recap page
  __main__.py             the command line
tests/                    one test file per code file
milestone_2_flow.html     the whole pipeline, running
milestone_2_recap.html    the closing page
```

Shared, at the project root: `docker-compose.yml`, [`dashboard/`](../../../dashboard/) (the Grafana board), [`generator/`](../../../generator/), [`answer_key/`](../../../answer_key/), [`compare/`](../../../compare/), [`drills/`](../../../drills/), [`scorecard/`](../../../scorecard/).

## 2. The containers

`docker compose --profile m2 up -d`, from the project folder.

| Container | Image | What it is | On your computer |
|---|---|---|---|
| `marigold-kafka-1` | `apache/kafka:4.4.0` | Broker 1, and the controller | `localhost:9192` |
| `marigold-kafka-2` | `apache/kafka:4.4.0` | Broker 2 | `localhost:9193` |
| `marigold-store` | `postgres:18.7` | The store | `localhost:5460`, user and password `marigold` |
| `marigold-dashboard` | `grafana/grafana:13.3.2` | The board | http://localhost:3050 , no login |

Kafka runs with no ZooKeeper. Broker 1 has the roles `broker,controller`, and broker 2 has `broker`. The controller is the part that knows which broker leads which partition.

Broker settings that matter:

| Setting | Value | Why |
|---|---|---|
| `auto.create.topics.enable` | `false` | A topic is made on purpose, never by a typing error |
| `default.replication.factor` | `2` | Every partition on both brokers |
| `min.insync.replicas` | `1` | With one broker down, `acks=all` still works. Notebook 6 changes it to 2, and watches the sender be refused |
| `log.retention.check.interval.ms` | `2000` | So the lab can show retention in seconds, not minutes |

## 3. A space: how one run is kept apart from another

| Space | Topic | Group | Schema in Postgres | Used by |
|---|---|---|---|---|
| `m2` | `transactions.m2` | `dashboard.m2` | `m2` | Your own runs, and the board |
| `m2_lab` | `transactions.m2_lab` | `dashboard.m2_lab` | `m2_lab` | The notebooks |
| another name | the same pattern | | | Each test, each measurement |

`--space NAME` on any command, or the variable `MARIGOLD_SPACE`.

## 4. The topic

| Setting | Value |
|---|---|
| Partitions | 3 |
| Copies (replication factor) | 2 |
| `retention.ms` | `-1`: keep for ever |

The message is the message of milestone 1: one line of JSON, eight fields. Kafka adds three things of its own to every message: the key, the partition with its offset, and a time. The sender sets that time to the message's `sent_time`.

That is why retention is `-1`. Kafka decides what is old by the message's time. This stream is dated 27 November 2026. With the usual seven days, a topic would delete it as soon as you ran the project a week later.

## 5. The sender (`sender.py`)

| Setting | Value | Why |
|---|---|---|
| `acks` | `all` | Wait until every copy that is in step has the message |
| `partitioner` | `murmur2_random` | The same rule as Kafka's own Java client: the same key lands in the same partition for every client |
| `linger.ms` | `5` | Wait five milliseconds to send several messages together |
| Key | The wallet, such as `W090` | One wallet in one partition |

With the wallet as the key, the 1,562 messages of the day land like this. It is the same on every computer, because the rule is fixed:

| Partition | Messages |
|---|---|
| 0 | 602 |
| 1 | 485 |
| 2 | 474 |

`--no-key` sends with no key. Kafka would then spread the messages in a way that changes from run to run. So the sender takes the partitions in turn (0, 1, 2, 0, …), and everybody gets the same numbers: 520, 521 and 521.

## 6. The store (`store.py`)

The two tables of milestone 1, in Postgres, with one new column.

| Table | Columns |
|---|---|
| `money_per_minute` | `minute`, `merchant_category`, `payments`, `amount_cents` |
| `wallet_balance` | `wallet_id`, `balance_cents`, `transactions`, **`lowest_cents`** |

```sql
INSERT INTO wallet_balance AS w (wallet_id, balance_cents, transactions, lowest_cents)
VALUES (%s, %s, 1, LEAST(0, %s))
ON CONFLICT (wallet_id)
DO UPDATE SET balance_cents = w.balance_cents + excluded.balance_cents,
              transactions  = w.transactions + 1,
              lowest_cents  = LEAST(w.lowest_cents, w.balance_cents + excluded.balance_cents)
```

`lowest_cents` is the lowest balance the store has ever seen for the wallet. A wrong order leaves no trace in a final balance: $1.80 + $50.00 − $36.40 is $15.40 in any order. It leaves one in `lowest_cents`.

`count` still only adds. The same message twice is still counted twice.

## 7. The reader (`reader.py`)

```python
event = json.loads(record.value())           # a message that is not JSON: the reader stops here
self.store.count(event)                      # 1. count
self.next_offset[record.partition()] = record.offset() + 1
self.uncommitted += 1
self.between(event)                          #    a crash here: read again from the last commit
if self.uncommitted >= self.commit_every:
    self.commit()                            # 2. commit the offset
```

| Setting | Value | Why |
|---|---|---|
| `group.id` | `dashboard.<space>` | Readers with this name share the partitions |
| `enable.auto.commit` | `false` | We commit by hand, after we have counted |
| `auto.offset.reset` | `earliest` | A group with no committed offset starts at the beginning of the log |
| `partition.assignment.strategy` | `range` | The simplest rule, and the same result every time |
| `session.timeout.ms` | `6000` | A reader that is silent for six seconds is taken for dead, and its partitions are given away |
| `commit_every` | `50` | One commit for every fifty messages |

Two details that cost people a night of sleep:

- **Commit what you counted, not what you fetched.** The reader asks for up to 200 messages at a time. If it commits "everything I was given" after counting 30, the other 170 are lost at the next crash. So `commit` sends the offsets in `next_offset`, which only move when a message is counted.
- **A tidy stop commits. A crash does not.** `close(commit=True)` is Ctrl+C. `close(commit=False)` is what a crash leaves behind.

A reader can be started in two ways:

| | How | Used for |
|---|---|---|
| In a group | `subscribe`. Kafka hands out the partitions, and takes them back in a rebalance | The real programs. Notebook 4. The drill "a reader joins" |
| With fixed partitions | `assign`. This reader takes partition 1, and no rebalance ever moves it | The other drills, so everybody gets the same numbers |

## 8. Lag (`kafka_tools.py`)

```sh
uv run python -m marigold_pipeline lag
```

```
lag of group dashboard.m2 on topic transactions.m2

  partition   log ends at   committed   lag
          0           602         602     0
          1           486         486     0
          2           474         474     0
        all          1562        1562     0
```

Lag is "where the log ends" less "what the group has committed", per partition. It is the first number to look at when the dashboard is late. Because the readers commit every 50 messages, a healthy reader shows a lag of up to 49.

## 9. One run on the stream's own clock (`pipeline.py`)

`play(keyed, drill)` sends the 1,562 messages in the order the phones sent them. A drill names moments of the stream. When the stream reaches one, `play` first lets every running reader catch up, then does what the drill says. So a drill always falls between the same two messages.

```sh
uv run python -m marigold_pipeline play --drill crash-the-reader
```

A run takes five to ten seconds. Kafka, the readers and Postgres are real. Only the clock is the stream's own.

## 10. The drills

| Drill | Command | What it does | Result |
|---|---|---|---|
| A quiet day | `... play` | Nothing is stopped | lost 0, counted twice 1 |
| No key, one reader stopped | `... play --no-key --drill stop-one-reader` | Reader 2 is down from 12:12:00 to 12:12:10 | 99 wallets below zero. `W090`: -$34.60 |
| The same, with the key | `... play --drill stop-one-reader` | The same ten seconds | 0 wallets below zero because of order |
| Stop the readers | `uv run python -m drills.stop_the_reader --milestone 2` | All three down from 12:20:00 to 12:20:10 | lost 0 |
| Crash the reader | `uv run python -m drills.crash_the_reader --milestone 2` | Three crashes between count and commit | counted twice 63 |
| A reader joins | `... play --drill a-reader-joins` | A second reader joins a real group at 12:20:33 | counted twice 13. Partition 2 moves |
| A broken message | `... play --drill a-broken-message` | The message sent at 12:27:07 is cut off | lost 254, counted twice 144. Partition 0 stops |
| Stop the broker | `uv run python -m drills.stop_the_broker --milestone 2` | Broker 2 is stopped for 8 seconds, on real time | Measured. See the scorecard |
| Stop the store | `uv run python -m drills.stop_the_store --milestone 2` | Postgres is stopped for 8 seconds, on real time | Measured. See the scorecard |

Every "counted twice" above has 1 in it that is no drill at all: the payment `W011-0004`, which the app sends twice, four seconds apart, on every run.

**The crash, in numbers.** The reader had counted some messages since its last commit. All of them are read again.

| Crash | Read again |
|---|---|
| The first | 6 |
| The second | 23 |
| The third | 33 |
| **In all** | **62** |

In milestone 1 the same three crashes cost 3. Kafka did not make the reader worse. Committing every 50 did, and we chose that for speed.

**The broken message.** `W099-0005` is cut off after 58 characters. It is in partition 0. The reader of partition 0 fails on it, is started again, reads from its last commit, counts the messages before it again, and fails again. After three restarts the operator gives up. Every message behind it in partition 0 is never counted: 254 transactions. The other two partitions are fine.

These numbers are exact: the run itself knows every message it sent, and every time one was counted. The compare script sees only the totals per wallet, and for this drill it says "lost 147, counted twice 38". In a wallet that both loses transactions and has others counted twice, one hides the other. It prints a warning when a run both loses and doubles. For such a run, read the two exact lines that `play` prints: "never counted" and "counted a second time".

## 11. Tests

The tests need Kafka and Postgres to be running. If they are not, every test is skipped with one line that says what to type.

| Test file | What it proves |
|---|---|
| `test_store.py` | The Postgres store counts as the SQLite one did, and remembers the lowest balance |
| `test_sender.py` | The same key always lands in the same partition. With no key the partitions are taken in turn |
| `test_reader.py` | A reader commits only what it counted. A tidy stop commits, a crash does not. A second group reads everything from the start |
| `test_pipeline.py` | **Every planted case has two tests.** Case 3: no key puts `W090` at -$34.60; the key keeps it at zero. Cases 2, 4, 5 and 6 are seen here and fixed in milestone 3: each has one test for the fault, and one that proves the number is the same on a second run |
| `test_scripts.py` | Three real readers in a real group share three partitions, and a reader that leaves gives its partition to another |
| `test_drills.py` | Each drill command prints its numbers |
| `test_notebook_parity.py` | Eight notebooks, run with no error. What the notebooks saved equals the production code |
| `test_words.py` | Every word means the same on the pages, in the README and in the glossary |
| `test_flow_page.py` | Every number on the flow page and the recap page comes from the code |

## 12. Where each part is built

| Notebook | Teaches | Design sections | Code |
|---|---|---|---|
| `01_from_a_file_to_a_topic` | Broker, topic | HLD 2; LLD 2, 4 | `kafka_tools.py`, `sender.py` |
| `02_three_partitions` | Partition | HLD 3; LLD 4, 5 | `sender.py` |
| `03_the_key` | Key | HLD 3; LLD 5, 6 | `sender.py`, `store.py` |
| `04_a_group_of_readers` | Consumer group, rebalance | HLD 4; LLD 7 | `reader.py` |
| `05_commit_and_lag` | Commit, lag | HLD 5; LLD 7, 8 | `reader.py`, `kafka_tools.py` |
| `06_two_brokers` | Replication, acks | HLD 6; LLD 2 | `docker-compose.yml` |
| `07_how_long_and_how_fast` | Retention, compaction, batching | LLD 4, 5 | `kafka_tools.py` |
| `08_the_production_version` | The same logic as a tested program. The scorecard | HLD 9; LLD 9, 10 | `pipeline.py`, `tests/` |

## 13. What is still wrong

| What we have | What is missing |
|---|---|
| A log on two brokers | Nothing. That part is done |
| Three readers that share the work, in order | Readers that count nothing twice: after a crash, after a rebalance, after the app's own retry |
| A reader that stops on a message it cannot read | A reader that sets that message aside and moves on |
| A number for every minute | The right minute for a phone that was offline |

**After any restart some transactions are counted twice. And one broken message stops its partition for ever.** Milestone 3 makes every transaction count once.
