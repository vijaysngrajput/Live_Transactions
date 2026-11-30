# LLD: Milestone 7, run it live

**Status:** Final; built
**Satisfies:** [HLD](HLD.md)

## 1. Files

```
src/milestone_7_live/
  marigold_pipeline/
    config.py        the places; the watermark, the hold, the spend alert, sale day, adding partitions,
                     the alert drill, and the two alerts' thresholds (rules.yml must say the same)
    job.py           milestone 6's Flink job, with the spend alert, a bug switch, writes to ClickHouse
    serving.py       ClickHouse: its tables, and reading them
    monitor.py       lag, how far behind, how fresh, the dead-letter count, late events: every two seconds
    alerts.py        the spend alerts, against the answer key
    batch_total.py   the nightly batch total, from the log
    pipeline.py      one run of the stream at thirty times real speed, with a drill
    flink.py  store.py  sender.py  kafka_tools.py  objectstore.py  registry.py  schemas.py
    measure.py  flow_data.py  __main__.py
dashboard/boards/pipeline_health.json           the health board
dashboard/provisioning/alerting/rules.yml       two alerts: behind by more than a minute of the stream; the newest
                                                number more than ten seconds old
```

## 2. The containers

`docker compose --profile m7 up -d`: milestone 6's, and `marigold-clickhouse`, ClickHouse 26.10.17.2, HTTP on port 8124. The Flink containers mount this folder at `/opt/marigold_live`.

## 3. The job's additions

| Part | How |
|---|---|
| Spend alert | In `Wallets`: a list state of the wallet's payments of the last five minutes of event time, up to the payment counted; over 15000 cents and not already raised: a record to the side output `spend-alert`, written to `spend_alerts` |
| Serving | `Serving.insert`: one HTTP insert per changed row into a ReplacingMergeTree, a plain insert (`async_insert=0`): the answer comes when the row is written, so a failure is retried. ClickHouse's own gathering (`async_insert=1&wait_for_async_insert=1`) made each payment wait for its gathering timer, one at a time, and the job counted a backlog far slower: tried, and not kept. The small parts are merged in the background. The rate is the scorecard's backlog row |
| How far behind | `money_per_minute.newest_sent_ms`: the newest message counted, by the time it was sent. The sender stamps each Kafka message with the same time, read as UTC as the job reads it |
| The bug | `--bug-double-refunds`: a refund adds twice its amount to the balance |
| New partitions | `partition.discovery.interval.ms` 1000 on the Kafka source |

## 4. The drills

| Drill | What happens | Wanted |
|---|---|---|
| none | A quiet day | Lost 0; the spend alert equals the key; ClickHouse equals the key |
| `sale-day` | 12:50 to 12:52: nine more payments for each real one, at M18 | Lost 0, counted twice 0, less the sale's own payments; the busiest copy and the most behind, measured |
| `add-partitions` | At 12:40 the topic grows from 3 to 6 | Lost 0; the wallets on two partitions, counted |
| `a-bug-that-doubles-refunds` | Refunds counted twice; then both stores emptied, and the log replayed through the fixed job | Wrong wallets measured; after the replay, equal to the key in both stores |
| `the-job-falls-behind` | At 12:20 the job is stopped with a savepoint for 20 s (`STOPPED_SECONDS`) while the phones keep sending, then started from it | The alert fires, then clears; lost 0, counted twice 0 |
| `kill-the-taskmanager` | Milestone 6's drill, with ClickHouse written too | Lost 0, counted twice 0, in both stores |

Every run ends the same way: it waits until the wallets hold every transaction sent and money per minute every payment (`store.counted`, `store.payments_counted`), or until neither has moved for 30 s. On a sale day the minutes' hot key is the one that finishes last. On `sale-day` and `the-job-falls-behind` the monitor then writes on for `CLEARS_WITHIN_SECONDS` (45 s: each rule looks at the last 20 s, every 10 s), so an alert that fired is seen to clear while the run is live.

## 5. Tests

| File | Proves |
|---|---|
| `test_pipeline.py` | A quiet day equal to the key in both stores; the spend alert equal to the key; sale day, with Grafana watched: nothing lost in either store, the busiest copy's share above a quiet day's, its wallets' alerts kept apart, and the behind alert as the samples say (past its line: fired and cleared; under it: quiet); adding partitions; the bug, the nightly batch total seeing every wrong wallet then none, and the replay equal to the key in both stores; the job stopped, with Grafana watched: past the alert's line, both alerts fired, the behind alert cleared while the monitor wrote, then caught up; the killed TaskManager: nothing lost or doubled in either store |
| `test_settings.py` | With no container: rules.yml uses config's two thresholds; the Kafka timestamp reads sent_time as UTC |
| `test_batch.py` | The nightly batch total equals the answer key |
| `test_flow_page.py`, `test_notebook_parity.py`, `test_words.py` | The pages, the notebooks, the words |

## 6. What is still wrong

Nothing, within this project. What belongs to other projects is named in the README.
