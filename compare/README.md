# The compare script

Is the dashboard right? This script holds the dashboard's two tables against the answer key and prints three counts. It is given, ready-made, and every milestone uses the same one.

```sh
uv run python -m compare --sqlite data/m1/dashboard.db
```

```
compare: the dashboard against the answer key

  lost               0   transactions the dashboard never counted
  counted twice      3   transactions counted more than once
  wrong minute       5   payments counted in a minute that is not their own
```

It exits with code 0 when the dashboard equals the answer key, and with 1 when it does not.

## How it counts

It reads only what the dashboard reads: two small tables that are already added up. It cannot see single transactions. So it counts places.

| Count | Table | How |
|---|---|---|
| **Lost** | `wallet_balance` | Wallet by wallet: the wallet has fewer transactions than the answer key |
| **Counted twice** | `wallet_balance` | Wallet by wallet: the wallet has more |
| **Wrong minute** | `money_per_minute` | A payment missing from one minute, and an extra payment in another minute |

A payment missing from a minute with no extra one elsewhere is lost. An extra one with none missing is counted twice. The three numbers it reports are the larger of the two tables.

## Its limits, said plainly

- If one run both **loses and doubles** payments, a lost one and a doubled one can look like one payment in the wrong minute. The wallets still show both, and the script prints a line that says so.
- If **one wallet** both loses a transaction and has another counted twice, the wallet's count is right again, and neither is seen. Milestone 2's broken-message drill does that on a large scale: the script says 147 lost where 254 were never counted. From milestone 2 on, `play` also prints two exact lines of its own, "never counted" and "counted a second time", because the run knows every message it sent.
- If a whole stretch of minutes is counted twice, a payment missing from one of them is hidden.
- A table with the right counts and the wrong money is reported on its own line: "right count, wrong money".

Its tests do not use any pipeline. They build tables with a known number of lost, doubled and moved transactions, and ask the script.

```sh
cd compare && uv run pytest
```

## The two tables

Every milestone fills the same two, with the same columns. `tables.py` reads them from the store. Milestone 1 uses SQLite. A later milestone adds a reader for its own store, and the compare itself does not change.

| Table | Columns |
|---|---|
| `money_per_minute` | `minute`, `merchant_category`, `payments`, `amount_cents` |
| `wallet_balance` | `wallet_id`, `balance_cents`, `transactions` |
