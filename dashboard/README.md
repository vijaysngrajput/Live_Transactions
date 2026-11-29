# The dashboard

A Grafana board with its panels already drawn. It is given, ready-made. It is empty until your pipeline fills the two tables.

![The board, filled by one run of milestone 2](../images/dashboard.png)

It is started with the other containers, from the project folder:

```sh
docker compose --profile m2 up -d
```

Then open http://localhost:3050 . No login is asked.

## What it reads

The board reads the store, and nothing else. It never sees a message. That is the rule of the whole project: a dashboard reads a small table that is already added up.

| Panel | Reads |
|---|---|
| Paid in the newest minute | `money_per_minute`, the newest minute |
| Transactions counted | `wallet_balance`. The phones send 1,561 on the fixed day. More means some were counted twice |
| Paid in shops, in all | `money_per_minute`. The answer key says $17,672.97. Milestone 2 shows $15.95 more: the payment the app sends twice |
| Wallets seen below zero | `wallet_balance.lowest_cents`. Red when it is not 0 |
| Money paid in shops, per minute | `money_per_minute`, one bar per minute, one colour per kind of shop |
| Payments, per minute | The same, counted |
| The ten lowest wallets | `wallet_balance` |

The time range is fixed to the stream's day: 27 November 2026, 11:30 to 13:00. One clock for everybody, so the board is set to show the times as they are written.

## Which run it shows

The box at the top, **Run**, holds the name of a space: a schema in the store. It starts as `m2`, your own run of milestone 2. Fill it from the milestone's folder:

```sh
uv run python -m marigold_pipeline play
```

Type another name in the box to look at another run, such as `m2_lab` for the notebooks.

## Files

| File | Holds |
|---|---|
| `boards/marigold_pay.json` | The board |
| `provisioning/datasources/store.yml` | Where the store is |
| `provisioning/dashboards/boards.yml` | Where Grafana finds the board |
