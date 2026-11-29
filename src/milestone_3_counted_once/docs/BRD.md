# BRD: Milestone 3, every transaction counted once

**Status:** Final; built
**Milestone:** 3 of 7 (see the project [README](../../../README.md#milestones))

> **What this document is.** A business requirements document (BRD) says what the business needs and why. It uses business words and as little technology as it can. Read it first. Next, read the [HLD](HLD.md) to see what is built.

## 1. The business problem

Milestone 2 gave Marigold Pay a log that survives a stopped server, that three readers share, and that a second team can read. On a quiet day the dashboard is right.

But a day is never quiet for long. Something restarts, and the dashboard shows money that never moved.

```mermaid
flowchart LR
    A["📱 Phones"] --> B["Kafka"]
    B --> C["⚙️ Three readers"]
    C --> D["📊 The dashboard"]
    C -. "a reader restarts:<br/>everything since its last commit is counted again" .-> X1(("❌"))
    A -. "the app sends one payment twice:<br/>both are counted" .-> X2(("❌"))
    B -. "one broken message:<br/>its partition stops for ever" .-> X3(("❌"))
    D -. "the store is down:<br/>the readers crash, and count again" .-> X4(("❌"))
```

| What is wrong, measured in milestone 2 | Who is hurt |
|---|---|
| A reader that crashes three times counts **62** transactions twice. A reader that joins the group counts **12** twice | The payments lead: the number is too high after every restart, and nobody can say by how much |
| The app sends one payment twice after a timeout, with the same id. Both are counted | The customer of wallet `W011`: their balance is $15.95 too low |
| One message that cannot be read stops its partition for ever: **254** transactions are never counted | Everybody. A third of the dashboard is frozen, and two thirds look healthy |
| The store is down for a few seconds. The readers crash, and each restart counts again: **91** counted twice | The person on call, who restarted them by hand |

All four are one problem: **the reader cannot tell a transaction it has already counted from a new one.** And the broken message adds a second: **one bad message stops all good ones behind it.**

## 2. The question to answer

The same question, asked by the payments lead at any moment:

> How much money moved in the last minute, how old is that number, and can I trust it?

This milestone is about the word *trust*. "Can I trust it" now means: **after any restart, any retry, any message sent twice, any broken message, does every transaction still count exactly once?**

## 3. The people

| Who | What they need from this milestone | What goes wrong if we get it wrong |
|---|---|---|
| 🧑‍💻 The payments lead on call | The number is right after a restart, with nobody fixing it by hand | They stop trusting the dashboard, and ask finance at the end of the day |
| 👛 Customers | A payment counts once, even when the app sends it twice | Their balance is wrong |
| 🧰 The person on call for the pipeline | A store that blinks is survived without them. A broken message is set aside, with its reason, for them to look at in the morning | They are woken up to restart readers |
| 📱 The app team | To be told which messages were broken, and why | The same bug ships again |
| 🎓 Learner | To know what "exactly once" really means, where it holds, and what it costs | They say "Kafka gives exactly once" in an interview, and cannot answer the follow-up |

## 4. What the business has today, and what it wants

| Today, after milestone 2 | Wanted |
|---|---|
| A restart counts again everything since the last commit | A restart counts nothing twice |
| A payment sent twice is counted twice | A payment with an id already counted changes nothing |
| A store that blinks crashes the readers | The readers wait, try again, and carry on |
| One broken message stops its partition for ever | The broken message is set aside with its reason. Everything behind it is counted |
| Nobody can put a fixed message back | A set-aside message can be fixed and sent again, and is counted once |

## 5. Business rules

The rules of milestones 1 and 2 stay. These are added.

| Rule | Decision |
|---|---|
| What makes two messages the same transaction | The same `transaction_id`. Nothing else. Two payments of the same amount at the same shop with two ids are two payments (wallet `W044` has two such coffees, and both are real) |
| A store that does not answer | Try again, waiting longer each time. Give up after about a minute, and stop the reader with a clear reason. Never count a transaction while the store is down |
| A message that can never be counted | Not valid JSON, or a field missing. It is not tried again. It goes to a dead-letter queue with the reason, the partition and the offset. The partition carries on |
| A set-aside message | A person looks at it. If it can be fixed, the fixed message is sent again. It counts once, like any other |
| What "counted once" promises | Inside our pipeline, from the log to the store. It does not reach back into the app: if the app sends one payment twice with two different ids, that is two payments |

## 6. What this milestone must deliver

1. The three delivery guarantees, at most once, at least once and exactly once, each run on the same drill and measured.
2. A reader for which the same transaction twice changes nothing: after three crashes, a reader joining, and the payment the app sends twice, counted twice **0**.
3. A store that is down for twenty seconds, survived by trying again: lost **0**, counted twice **0**, no restart by hand.
4. The broken message set aside in a dead-letter queue, with its reason. Never counted **0**, where it was 254.
5. A way to put a fixed message back, and the proof that it is counted once.
6. The cost, measured: how much slower a reader is when it counts each transaction once.
7. The third row of the scorecard, with every number measured.

## 7. Scope

**In scope:** count every transaction once, inside the pipeline. Survive a store that blinks. Set aside what can never be counted. Measure what it costs.

**Out of scope for this milestone:**

| Not yet | Arrives in |
|---|---|
| A message that changes its shape | Milestone 4 |
| A payment in the minute it happened | Milestones 5 and 6 |
| Alerts when the dead-letter queue grows | Milestone 7 |
| Exactly once across two companies' systems | Not in this project. It needs the other side to keep an id too |

## 8. Success criteria

- A reader crashes three times: counted twice **0**, where milestone 2 counted **62**. Lost **0**.
- A second reader joins the group: counted twice **0**, where milestone 2 counted **12**.
- The payment the app sends twice is counted once. Wallet `W011` equals the answer key.
- The store is down for twenty seconds while the stream plays: lost **0**, counted twice **0**, and no reader is restarted by hand.
- One broken message: never counted **0**, where milestone 2 had **254**. The message is in the dead-letter queue with its reason.
- The broken message, fixed and sent again, is counted once.
- On a quiet day the dashboard equals the answer key: lost **0**, counted twice **0**. Wrong minute stays at **5**, until milestone 5.
- The price is measured, not guessed: the scorecard says how many transactions a second a reader counts with and without the check.

## 9. Assumptions

- All data is fictional and generated. It does not describe any real company.
- The stream is the fixed stream of milestone 2, with the payment sent twice and the broken message.
- Everything runs on one laptop, in Docker, as in milestone 2.
