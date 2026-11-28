# BRD: Milestone 1, Two scripts, and what they lose

**Status:** Final; built
**Milestone:** 1 of 7 (see the project [README](../../../README.md#milestones))

> **What this document is.** A business requirements document (BRD) says what the business needs and why. It uses business words and no technology. Read it first. Next, read the [HLD](HLD.md) to see what is built.

## 1. The business problem

Marigold Pay is a fictional wallet app. A customer adds money to their wallet. Then they pay in shops by tapping their phone.

Every tap is one **transaction**. The phone sends it to Marigold Pay the moment it happens. Marigold Pay wants to see its money move **now**, not tomorrow morning.

Today it has nothing between the phones and the people who need the numbers. This milestone builds the first, simplest thing that works: two small programs. Then it stops one of them for ten seconds, and counts what was lost.

```mermaid
flowchart LR
    A["📱 A customer taps<br/>a phone in a shop"] --> B["✉️ The phone sends<br/>one transaction"]
    B --> C["⚙️ Something adds up<br/>as each one arrives"]
    C --> D["📊 Money per minute<br/>and every wallet's balance"]
    D --> E["🧑‍💻 The payments lead on call<br/>reads it, right now"]
    C -. "what if this part<br/>stops for ten seconds?" .-> X(("❓"))
```

## 2. The question to answer

The payments lead is the person on call for payments. At any moment of the day they ask:

> How much money moved in the last minute, how old is that number, and can I trust it?

It has three parts. The number must be **correct**. It must be **fresh**: a few seconds old, not an hour. And it must **survive**: still be right after a part of the system was stopped.

This milestone answers the first two on a quiet day. It shows that the third is not answered yet.

## 3. The people

Three groups use the live numbers. Each is hurt in a different way when they are wrong.

| Who | What they read | What they do with it | What a wrong number does |
|---|---|---|---|
| 🧑‍💻 The payments lead on call | Money per minute | A drop means shops cannot take payments. They wake people up | A drop that is not real sends them chasing a fault that is not there. A doubled number hides a real drop |
| 👛 Customers | Their wallet balance | They decide if they can pay | A payment counted twice is money that seems to vanish. A lost top-up is money that never arrived |
| 🛡️ The risk team | An alert when one wallet spends a lot in a few minutes | They stop the next payment | An alert that is late is too late. Not built in this milestone |
| 🎓 Learner | All of it | Learns what a crash does to a number | |

## 4. What the business has today

One kind of message arrives from the phones: a transaction. There are three kinds of transaction.

| Kind | What the customer did | What it does to the wallet |
|---|---|---|
| Top-up | Added money to the wallet | The balance goes up |
| Payment | Paid in a shop | The balance goes down |
| Refund | Got money back from a shop | The balance goes up |

The business wants two tables, kept up to date as the transactions arrive:

| Table | What one row is | Read by |
|---|---|---|
| Money per minute | One minute and one kind of shop: how many payments, and how much money | The payments lead |
| Wallet balance | One wallet: its balance, and how many transactions made it | Customers |

A third output, the spend alert for the risk team, arrives in milestone 5.

## 5. Business rules

| Rule | Decision |
|---|---|
| Money per minute | Payments only. Top-ups and refunds are not money paid in a shop |
| Kind of shop | The merchant's category: cafe, groceries, pharmacy, restaurant or transport |
| The balance | Top-ups and refunds add to it. Payments take from it |
| A wallet at the start | Empty. The first thing a customer does is add money |
| A wallet is never below zero | A payment larger than the balance is refused by the phone, so it is never sent |
| The minute of a payment | The minute it **happened**. This milestone does not manage that yet: see section 8 |
| Money | Whole cents, US dollars |
| The day | Friday 2026-11-27, from 11:30 to 13:00. One clock for everybody: no time zones |

## 6. What this milestone must deliver

1. The two tables, filled while the transactions arrive, by two small programs.
2. Both tables held against the answer key on a quiet day.
3. The same again with the adding-up program stopped for ten seconds, and the count of what was lost.
4. A way to lose nothing while that program is stopped.
5. A way for that program to carry on where it stopped.
6. An honest count of what a crash still costs: transactions lost, or transactions counted twice.
7. The first row of the scorecard, with every number measured.

## 7. Scope

**In scope:** move transactions from the phones to the two tables with plain programs, break it in two ways, and repair the first.

**Out of scope for this milestone:**

| Not yet | Arrives in |
|---|---|
| More than one reader, and events that survive a dead disk | Milestone 2 |
| A crash that costs nothing: every transaction counted exactly once | Milestone 3 |
| A message that changes its shape | Milestone 4 |
| A payment in the minute it happened, when the phone was offline. The spend alert | Milestones 5 and 6 |
| Heavy load, monitoring, recovery from our own bug | Milestone 7 |

Never in this project: a clever calculation, fraud models, a cloud account, AI.

## 8. Success criteria

- On a quiet day, all **1,561** transactions are counted once: lost **0**, counted twice **0**.
- With nothing between the two programs, ten seconds of downtime lose **4** transactions: three payments ($2.52, $5.63, $27.06) and one top-up of $50.00. The customer who added $50.00 sees a balance of **-$49.91**.
- With the events kept in between, the same ten seconds lose **0**.
- A crash at the worst moment still costs something. With three crashes: **3** transactions counted twice, or **3** lost. Wallet `W106` shows **-$4.96** where the answer key says **$14.82**.
- **5** payments sit in the wrong minute, on every run. They come from two phones that had no signal. This milestone reports them and does not explain them.

## 9. Assumptions

- All data is fictional and generated. It does not describe any real company.
- The stream of transactions is fixed. Every learner gets the same 1,561 transactions in the same order, so every number in this document can be reproduced.
- The answer key is worked out from what really happened, by code that shares nothing with the two programs.
