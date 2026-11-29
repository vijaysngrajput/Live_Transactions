# BRD: Milestone 2, Kafka: one log, many readers

**Status:** Final; built
**Milestone:** 2 of 7 (see the project [README](../../../README.md#milestones))

> **What this document is.** A business requirements document (BRD) says what the business needs and why. It uses business words and as little technology as it can. Read it first. Next, read the [HLD](HLD.md) to see what is built.

## 1. The business problem

Milestone 1 ended with a pipeline that works on a quiet day. Marigold Pay's money moves from the phones to the dashboard through two programs and one file.

That file is now the weakest part of the company.

```mermaid
flowchart LR
    A["📱 Phones"] --> B["📄 One file<br/>on one disk"]
    B --> C["⚙️ One reader"]
    C --> D["📊 The dashboard"]
    B -. "the disk dies:<br/>every payment of the day is gone" .-> X1(("❌"))
    C -. "lunchtime is too much<br/>for one reader" .-> X2(("❌"))
    B -. "the risk team wants<br/>to read it too" .-> X3(("❌"))
```

| What is wrong | Who is hurt |
|---|---|
| The events are one file on one disk. If the disk dies, they die | Everybody. There is no second copy of the day's money |
| There is one reader, and a second one would count every line again. It cannot be made faster | The payments lead, on the busiest day |
| A second team cannot read the file without their own copy | The risk team, who want the same payments for their alert |
| The file only grows | The person who is on call when the disk is full |

## 2. The question to answer

The same question as before, asked by the payments lead at any moment:

> How much money moved in the last minute, how old is that number, and can I trust it?

This milestone is about the third part. "Can I trust it" now also means: **is it still right when a disk dies, when a reader stops, and when we add readers because it is busy?**

## 3. The people

| Who | What they need from this milestone | What goes wrong if we get it wrong |
|---|---|---|
| 🧑‍💻 The payments lead on call | The number is still there after a machine is lost. The pipeline keeps up at lunchtime | They are blind exactly when it is busy |
| 👛 Customers | Their top-up is counted before the payment they make with it | Their balance shows below zero. Or the payment is refused |
| 🛡️ The risk team | To read the same payments, at their own pace, without asking us | They build a second, different copy of the truth |
| 🧰 The person on call for the pipeline | One number that says if the pipeline is healthy | They find out from the payments lead |
| 🎓 Learner | To know what each part of Kafka is for | They know commands, and cannot answer a follow-up question |

## 4. What the business has today, and what it wants

| Today, after milestone 1 | Wanted |
|---|---|
| One copy of the events | Two copies, on two machines |
| One reader | Three readers that share the work |
| One team can read | Any team can read, each from its own place |
| "How many lines is the reader behind?" is a command somebody types | One health number per part of the log |
| The dashboard is a printed table | A real board that the payments lead keeps open |

## 5. Business rules

The rules of milestone 1 stay. Three are added.

| Rule | Decision |
|---|---|
| The order of one wallet | A wallet's transactions must be counted in the order they were sent. A top-up before the payment made with it |
| The order of two different wallets | Does not matter. Nobody can see it |
| A wallet is never below zero | If the dashboard has ever seen a wallet below zero, something reached it in the wrong order, or was counted twice. The store now remembers the lowest balance of every wallet |
| A payment the app sends twice | It is one payment. The phone sends the same id both times. From this milestone the stream has one such payment: `W011-0004`, $15.95 |
| How long events are kept | For ever, for now. The stream is one fixed day, and it must be readable again |

## 6. What this milestone must deliver

1. The events in a log that is kept on two machines, and that many readers can read.
2. Three readers that share the work, and the count of how much faster that is.
3. One wallet's transactions in order, with the proof: the same stream with and without the fix.
4. A health number that says how far behind each reader is.
5. The dashboard as a real board, reading the same two tables.
6. An honest count of what a restart, a new reader and a broken message still cost.
7. The second row of the scorecard, with every number measured.

## 7. Scope

**In scope:** replace the file with a log that is copied, shared and split. Keep order where it matters. Measure what it costs.

**Out of scope for this milestone:**

| Not yet | Arrives in |
|---|---|
| A restart, a new reader or a retry that counts nothing twice | Milestone 3 |
| A broken message that does not stop everything behind it | Milestone 3 |
| A message that changes its shape | Milestone 4 |
| A payment in the minute it happened | Milestones 5 and 6 |
| Alerts when the pipeline falls behind | Milestone 7 |

## 8. Success criteria

- On a quiet day, with the wallet as the key: lost **0**. Counted twice **1**: the payment the app sent twice.
- With no key, **99** of 120 wallets are seen below zero. Wallet `W090` is at **-$34.60**. With the wallet as the key, on the same stream: **0** because of order.
- All three readers stopped for ten seconds: lost **0**.
- One broker stopped while the stream plays: lost **0**.
- Three readers keep up with more transactions per second than one. The scorecard says how many.
- What is still wrong is counted, not hidden. A reader that crashes three times counts **62** transactions twice. A second reader that joins counts **12** twice. One broken message stops a third of the dashboard: **254** transactions are never counted.

## 9. Assumptions

- All data is fictional and generated. It does not describe any real company.
- The stream is the fixed stream of milestone 1, with one addition: the payment that the app sends twice.
- Everything runs on one laptop, in Docker. Two brokers on one laptop protect against a broker that stops. They do not protect against the laptop.
