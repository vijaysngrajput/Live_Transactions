# HLD: Milestone 7, run it live

**Status:** Final; built
**Satisfies:** [BRD](BRD.md)

> **What this document is.** A high-level design (HLD) names the parts and how data moves between them. Read it after the [BRD](BRD.md). The [LLD](LLD.md) gives the exact detail.

## 1. The pipeline diagram

Milestone 6's Flink job, and four new parts: the spend alert in the job, a serving store, a monitor with its board and alert, and a nightly batch total.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>, Avro v2"] --> T["Transport<br/><b>Kafka</b>"]
    T --> J["Processor<br/><b>one Flink job</b><br/>+ the spend alert"]
    J --> S[("Store<br/><b>Postgres</b>")]
    J --> C[("Serving store<br/><b>ClickHouse</b>")]:::changed
    S --> D["Dashboard<br/><b>Grafana</b>"]
    M["Monitor<br/>lag, how far behind"]:::changed --> H["Health board<br/>and its alert"]:::changed
    T -. "the whole log, once a night" .-> B["Nightly batch total"]:::changed
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## 2. Serve

A dashboard asks "money paid in shops in the last minute" again and again, for many people. It reads a **pre-added table**: one row per minute and category, written by the job. It never adds up the raw events at read time. The pre-added table is also written to **ClickHouse**, a store built to scan many rows; on the small pre-added table, Postgres is the faster read, so the board reads Postgres. The same question is measured on the raw events (the stream's payments copied 640 times: the row count is on the scorecard) and on the pre-added table, in both stores. On this laptop, Grafana still reads Postgres: it has no ClickHouse data source. ClickHouse is written, held against the answer key, and measured; pointing a board at it is one data source away.

ClickHouse keeps the newest version of each row: the job inserts a row with a newer version, and a query reads with `FINAL`.

## 3. Watch

A **monitor** samples every two seconds: the lag (messages the job has not committed), how far behind the job is (the newest message sent, less the newest message written, in the stream's own time), how fresh the newest number is (seconds since the job last wrote a total, while messages wait in Kafka; 0 when none wait, as the board then holds everything sent), the dead-letter count and the late events. A Grafana **health board** draws them. Two **alerts** fire: when a run is behind by more than a minute of the stream, and when the newest number is more than ten seconds old while the run is live (the **freshness promise**). Each one's text says what fell behind and what to do. `rules.yml` writes their thresholds with the same numbers as config (`BEHIND_ALERT_SECONDS`, `FRESH_PROMISE_SECONDS`), and a test holds `rules.yml` to them. A quiet minute stops both clocks, so it does not fire. To see it fire, a drill stops the job for twenty seconds of the computer's clock while the phones keep sending, then starts it again from its savepoint: ten minutes of the stream go by unread, and the job catches up. At the end of a run, the run waits until both the wallets and money per minute have counted everything sent (on a sale day the minutes' hot key finishes last), and on the two alert drills the monitor writes on for 45 s more (`CLEARS_WITHIN_SECONDS`), so an alert is seen to clear while the run is live.

## 4. Load

Sale day: from 12:50 to 12:52, ten times the traffic, the extra payments all at one merchant. The wallet is the key of the partitions, so the partitions stay even; the sale is two minutes of one category: two **hot keys** of money per minute. A key lives on one copy, so inside each of those minutes the copy that owns the hot key does nearly all the work. Measured: each hot key's share of its minute's payments, from the store; and, from Flink's own count per copy, the busiest copy's share of the whole day, next to a quiet day's. Two minutes of ninety move the day's share little: a hot key is found minute by minute.

Adding partitions while the stream runs: the producer sends a wallet's next messages to a new partition. A wallet's order is kept within a partition only, so every wallet that moved has its messages on two partitions. Measured: how many moved.

## 5. Recover

The drill ships a bug: every refund is given back twice. The repair: fix the code, empty both stores, start the fixed job with no checkpoint, and let it read the whole log again from the start. Each write sets a total: every row is written again, now right. The wait is for the replay itself: the store counts again from zero. The result is held against the answer key.

A **nightly batch total** adds the whole day up again from the log, with its own adding-up code. It shares only the data contract (`schemas.py`) with the job, so a bug in the job's counting is not a bug here. It is the second path of a Lambda architecture: slow, simple, and apart from the stream's logic. The repair by replay is the Kappa answer: one path, run again.

## 6. The spend alert

Keyed by wallet, the job keeps the wallet's payments of the last five minutes of event time, up to and including the one it counts: a payment that happened later, counted earlier, is not in the window. When they pass $150.00, it raises one alert, written to its own table; it is raised again only after the wallet has come back under the limit.

## 7. Key design decisions

| Decision | Why | What we give up |
|---|---|---|
| Write totals to ClickHouse as well as Postgres | A store built to scan many rows, measured next to Postgres; the compare script reads both | Two stores to keep in step; on the small pre-added table, Postgres is the faster read |
| The alert on how far behind, in the stream's time | A quiet minute must not fire it | It needs the Kafka timestamp of the newest message |
| Replay the log to repair | One path, the same code, proven against the key | The whole log must be kept |
| A nightly batch total too | Its own adding-up code: it catches a bug in the job's | A second path to run and keep |

## 8. Risks

| Risk | What we do |
|---|---|
| The two stores disagree | Both are held against the answer key on every run |
| The alert never fires on a laptop | Measured, and said plainly if so |
| A replay of a long log is slow | Measured: the seconds the whole day took |
