# Proposal: the event, the fixed stream, the planted cases, and the answer key

**Status:** built, and waiting for the owner's review. On 2026-11-28 the owner asked for milestone 1 to be completed in one go. So the three things this proposal covers were built without a stop for approval. Section 7 lists every decision that was made for the owner, so each can still be changed. Section 8 lists where the project document and reality disagree.

The project plan asks for three proposals before milestone 1:

1. The exact fields of the event.
2. The fixed stream: how many wallets, merchants and transactions, over how many minutes.
3. The planted cases, with their moments and amounts, and the hand-worked answer key.

The code is the truth for each: [`generator/`](../generator/) and [`answer_key/`](../answer_key/).

## 1. The event

One kind of message. One line of JSON, eight fields, every value text.

```json
{"transaction_id": "W031-0002", "wallet_id": "W031", "kind": "payment", "amount": "4.80", "merchant_id": "M06", "merchant_category": "cafe", "event_time": "2026-11-27T12:14:40.000", "sent_time": "2026-11-27T12:18:21.300"}
```

| Field | Type | Example | Rule |
|---|---|---|---|
| `transaction_id` | text | `W031-0002` | Made by the phone: the wallet, and the phone's own running number. The same id is sent again when the app retries |
| `wallet_id` | text | `W031` | `W001` to `W120` |
| `kind` | text | `payment` | `top_up`, `payment` or `refund` |
| `amount` | text, two decimals | `4.80` | Dollars and cents. Always above zero. The kind says which way the money moves |
| `merchant_id` | text, may be empty | `M06` | `M01` to `M20`. Empty for a top-up |
| `merchant_category` | text, may be empty | `cafe` | `cafe`, `groceries`, `pharmacy`, `restaurant`, `transport`. Empty for a top-up |
| `event_time` | timestamp, to the millisecond | `2026-11-27T12:14:40.000` | When it happened, on the phone's clock |
| `sent_time` | timestamp, to the millisecond | `2026-11-27T12:18:21.300` | When the phone managed to send it |

Why `amount` is text in dollars: milestone 4 renames it and sends cents. Then every amount is 100 times too high, and still a valid number. That case needs dollars here.

Why there is no time zone: one clock for everybody. Time is hard enough in this project without zones.

## 2. The fixed stream

| Thing | Value |
|---|---|
| The day | Friday **2026-11-27**, from **11:30** to **13:00**: 90 minutes |
| Transactions | **1,561**: 358 top-ups, 1,152 payments, 51 refunds |
| Money paid in shops | $17,672.97 |
| Wallets | 120. Every wallet is empty at 11:30, so a customer's first transaction is a top-up |
| Merchants | 20, in 5 categories |
| Rate | About 10 a minute before 12:00, about 22 a minute from 12:00 to 12:45, about 15 after |
| Rows in the answer key | 394 minute-and-category rows, 120 wallets |
| Seed | `20261127`. The same seed gives the same stream, on every computer |
| Send delay | 0.15 to 0.9 seconds for a normal phone |

Three rules keep the stream checkable with a pencil:

- **A wallet is never below zero** in the true order.
- **Only hand-chosen phones are late.** No normal send crosses the end of a minute. So "wrong minute" is exactly the payments of the two offline phones.
- **Only one wallet reaches the alert limit.** No random wallet pays more than $120.00 inside five minutes.

Seven wallets are hand-chosen and are left out of the random part: `W031`, `W077`, `W102`, `W058`, `W059`, `W044`, `W090`.

**Two lists are kept apart.** `generator/generate.py` first makes what really happened: each transaction with the true moment it happened. Then it makes what the phones send. The answer key is worked out from the first list, by `generator/truth.py`, which shares no code with any pipeline.

### The three outputs

| Output | One row | Built in |
|---|---|---|
| `money_per_minute` | `minute`, `merchant_category`, `payments`, `amount_cents`. Payments only | Milestone 1 |
| `wallet_balance` | `wallet_id`, `balance_cents`, `transactions` | Milestone 1 |
| `spend_alerts` | A wallet that pays more than **$150.00** inside **five minutes** | Milestone 5 |

## 3. The planted cases

Sixteen cases. Each has its moment in the stream. The full list, with every event, is in [`answer_key/planted_cases.json`](../answer_key/planted_cases.json).

| # | Case | Moment, and what is planted | First seen | Fixed in |
|---|---|---|---|---|
| 1 | The reader is stopped for ten seconds | 12:20:00 to 12:20:10. Four messages: `W047-0010` $2.52, `W092-0014` $5.63, `W037-0001` top-up $50.00, `W002-0017` $27.06 | 1 | 1 |
| 2 | The reader crashes between writing and saving its place | Three crashes: `W098-0001` top-up $60.00 (11:47:05), `W106-0007` payment $19.78 (12:20:32), `W024-0011` refund $8.21 (12:41:17) | 1 | 3 |
| 3 | A top-up and a payment in the wrong order | `W090`: $1.80 in the wallet. Top-up $50.00 at 12:12:03.000, payment $36.40 at 12:12:04.200. Swapped: -$34.60 | 2 | 2 |
| 4 | The app sends one payment twice | Switched on from milestone 2 | 2 | 3 |
| 5 | A reader joins or leaves the group | A drill of milestone 2, at 12:20:30 | 2 | 3 |
| 6 | One message is not valid | Switched on from milestone 2, at 12:25:00 | 2 | 3 |
| 7 | The store is down for twenty seconds | A drill of milestone 3, 12:22:00 to 12:22:20 | 3 | 3 |
| 8 | The app adds a field | Switched on in milestone 4, from 12:30:00 | 4 | 4 |
| 9 | The app renames `amount` and sends cents | Switched on in milestone 4, from 12:35:00 | 4 | 4 |
| 10 | A phone was offline for four minutes | `W031`: no signal 12:14:10 to 12:18:21. Payments at 12:14:40 ($4.80), 12:15:55 ($23.15), 12:17:05 ($2.90), all sent at 12:18:21 | 4 | 5 |
| 11 | A phone was offline for forty minutes | `W077`: payments at 11:53:20 ($31.00) and 12:01:45 ($12.60), sent at 12:33:20 | 5 | 6 |
| 12 | One partition gets no events for a while | A drill of milestone 5 | 5 | 6 |
| 13 | A phone's clock is two hours ahead | `W102`: top-up at 12:10:00 and payment $6.25 at 12:26:30. Its `event_time` says 14:10 and 14:26 | 5 | 6 |
| 14 | Ten times the traffic for two minutes | A drill of milestone 6, 12:50 to 12:52 | 6 | 7 |
| 15 | One merchant takes most of the traffic | A drill of milestone 7, merchant `M18` | 7 | 7 |
| 16 | We ship a bug that doubles refunds | A drill of milestone 7 | 7 | 7 |

Cases 1, 2, 3, 10, 11 and 13 are events of the fixed stream, and they are built. The others are switched on by a later milestone, or are drills. Their moments are fixed here. Their wrong numbers are written into the file when the milestone is built and measured, never before.

Cases 10 and 11 are **in the numbers from milestone 1 on**, as "wrong minute 5". The plan says they are first seen in milestones 4 and 5. Both are true: the count is visible at once, and it is explained and named later.

### Things that look wrong and are not

| | What you see | Why it is right |
|---|---|---|
| A | `W044` pays $3.75 at Kettle & Cup at 12:08:12, and again at 12:08:47 | Two coffees. Two different ids |
| B | Minute 11:43 has no transactions at all | Nobody paid |
| C | About twice as many transactions from 12:00 | Lunch |
| D | `W059` pays $149.50 in three payments inside 4 minutes 45 seconds | Fifty cents under the alert limit. No alert |

And one true alert: `W058` pays $58.00, $47.50 and $49.00 from 12:36:10 to 12:39:20. That is $154.50 inside 3 minutes 10 seconds.

## 4. The answer key, by hand

Two files in [`answer_key/`](../answer_key/). A test fails when a file no longer equals what the generator makes.

| File | Holds |
|---|---|
| `answer_key.json` | The true count and total for every minute and category. The true final balance of every wallet, and how many transactions made it. The one true alert |
| `planted_cases.json` | Every planted case and every "looks wrong, is not" case |

Three rows worked by hand, so you can check the key with a pencil.

**Minute 12:20, cafe.** Three payments happened: $2.52, $5.63 and $2.86. The key says 3 payments, $11.01.

**Wallet `W037`.** Top-up $50.00. Payments $43.81 and $6.03: $0.16 left. Top-up $50.00. Payments $15.01, $5.09, $9.47, $10.57, $9.93: **$0.09** left. Nine transactions.

**Case 1.** The ten seconds lose the $2.52 and the $5.63 in the cafes: the dashboard shows 1 payment, $2.86. They lose `W037`'s first top-up: the dashboard shows $0.09 - $50.00 = **-$49.91**.

**Case 2, wallet `W106`.** True balance $14.82. Its payment of $19.78 counted twice: $14.82 - $19.78 = **-$4.96**. Lost: $14.82 + $19.78 = **$34.60**.

Notebook 2 of milestone 1 works the first two out again, and a test holds them against the key.

## 5. The compare script

It reads only what the dashboard reads: the two tables. It cannot see single transactions, so it counts places.

| Count | From | How |
|---|---|---|
| Lost | `wallet_balance` | A wallet with fewer transactions than the key |
| Counted twice | `wallet_balance` | A wallet with more |
| Wrong minute | `money_per_minute` | A payment missing from one minute, and an extra payment in another |

One limit, said plainly: a run that both loses and doubles payments can make "wrong minute" too high. The script says so when it sees both in the wallets. Its own tests build tables with a known number of lost and doubled transactions.

## 6. The drills of milestone 1

A drill happens at a moment of the **stream**, not of your clock. So it gives the same numbers at any playing speed.

| Drill | Moment | Result |
|---|---|---|
| Stop the reader, nothing between the scripts | 12:20:00 to 12:20:10 | lost 4 |
| Stop the reader, with the file | The same | lost 0, counted twice 0 |
| Crash the reader, count first | The three transactions of case 2 | counted twice 3 |
| Crash the reader, place first | The same | lost 3 |

## 7. Decisions made for the owner

Each of these was a choice. Say so if you want one changed.

| # | Decision | Why |
|---|---|---|
| 1 | The stream is **90 minutes** at lunchtime, not a whole day | Short enough to play in a second and to check by hand. Long enough for a phone that is offline for forty minutes |
| 2 | **The quiet minute is 11:43, before lunch**, not "at night" | A 90-minute stream has no night |
| 3 | `money_per_minute` holds **payments only** | It is what the payments lead watches. Top-ups and refunds change the balance only |
| 4 | `wallet_balance` has a `transactions` column | It is how the compare script counts lost and doubled transactions from a table that is already added up |
| 5 | Before milestone 5, the reader uses the minute of **`sent_time`** | "The minute a message arrives" must be the same on every run. Your computer's clock would give other numbers at every playing speed |
| 6 | The crash drill crashes the reader **three times**: a top-up, a payment, a refund | One crash is one transaction. Three show what each kind does to a balance |
| 7 | Milestone 1's store is **SQLite** | The plan says Postgres for milestones 1 to 6, and also "milestone 1: Python only". SQLite keeps milestone 1 free of Docker. Postgres arrives in milestone 2 |
| 8 | **No Grafana board yet** | It needs Docker and Postgres. In milestone 1 the dashboard is a printed table, the compare script and the live page. The board is built with milestone 2 |
| 9 | `spend_alerts` is built in **milestone 7** (first planned for milestone 5) | It needs a sliding window. The answer key has the true alert already |
| 10 | A fourth "looks wrong, is not" case: the wallet at $149.50 | It tests the alert limit from the safe side |
| 11 | `try_it.py --finished` runs the finished **logic** in plain Python, not the finished pipeline | The finished pipeline needs Docker. The first two minutes must not |
| 12 | The alert rule: more than $150.00 inside five minutes | The plan says "a set amount" |
| 13 | No `docker-compose.yml` yet | Milestone 1 has no container. The file is added with milestone 2, with one profile per milestone |

## 8. Where the project document and reality disagree

| The document says | What was found |
|---|---|
| The spike comes first, with a stop for approval | It was run beside milestone 1, which needs no emulator. Its report is [spike_emulator.md](spike_emulator.md). It ends with one decision for the owner: which Spark reads Kinesis on the comparison page |
| Floci, Flink and Spark might refuse a plain `http` address | None of them did |
| The Spark Kinesis connector may not support Spark 4 | There is no released jar for Spark 4. One can be built from source. It fails on a stream that was split or merged |
| Cases 10 and 11 are first seen in milestones 4 and 5 | They are in the numbers from milestone 1, as "wrong minute 5". Milestone 1 reports them and does not explain them |
| The cloud cost names its price page | AWS's own price page did not show the number when it was read on 2026-11-28. The estimate uses a third-party page, and says so |
| "Test the steps on a clean machine if you can" | Not done. Everything was run on one Mac. The Windows and Linux steps are not tested |
