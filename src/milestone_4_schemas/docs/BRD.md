# BRD: Milestone 4, the message changes shape

**Status:** Final; built
**Milestone:** 4 of 7 (see the project [README](../../../README.md#milestones))

> **What this document is.** A business requirements document (BRD) says what the business needs and why. It uses business words and as little technology as it can. Read it first. Next, read the [HLD](HLD.md) to see what is built.

## 1. The business problem

Milestone 3 counts every transaction once. But it trusts that every message looks the way it did on the day the pipeline was written. The app team releases every week. Two releases are planned for the fixed lunchtime:

```mermaid
flowchart LR
    A["📱 The app team<br/>releases"] --> B["Kafka"]
    B --> C["⚙️ Three readers"]
    C --> D["📊 The dashboard"]
    A -. "12:30: a new field" .-> OK(("✓ survives"))
    A -. "12:35: amount renamed" .-> X1(("❌ a third of the day set aside"))
    A -. "12:35: amount sent in cents" .-> X2(("❌ 100 times too high, and nothing alarms"))
```

| What goes wrong, measured on milestone 3's pipeline | Who is hurt |
|---|---|
| From 12:30 every message has a new field, `channel`. Milestone 3's reader ignores it | Nobody, this time. But nobody decided it was safe: it was luck |
| From 12:35 the field `amount` is renamed `amount_cents`. Every message after that misses its amount: **472** transactions are set aside and never counted | The payments lead: the last third of the day is missing |
| From 12:35 `amount` keeps its name and holds cents: "1840" where "18.40" was meant. Every message is valid. **Lost 0, counted twice 0**, and 115 dashboard cells are wrong, 63 wallets below zero | Everybody who reads money. No check fails. Nobody is told |

The problem is not a bug in the reader. It is that **the shape of a message is a promise between two teams, and nobody wrote it down.**

## 2. The question to answer

> How much money moved in the last minute, how old is that number, and can I trust it?

This milestone is about *trust* again. It now means: **when the app team changes the message, is the number still right, and is the bad change stopped before it reaches the dashboard?**

## 3. The people

| Who | What they need | What goes wrong if we get it wrong |
|---|---|---|
| 🧑‍💻 The payments lead | The dashboard is never quietly wrong after an app release | A number that is wrong by 100 times, on screen, with every check green |
| 📱 The app team | To know, before they release, whether a change will break the readers | They find out from the payments lead |
| 🧰 The data team | One written description of every message, with its versions | They read the app's code to guess the shape |
| 🎓 Learner | To say which schema changes are safe, which are not, and who must release first | "We use Avro" with no answer to "what happens when you rename a field?" |

## 4. What the business has today, and what it wants

| Today, after milestone 3 | Wanted |
|---|---|
| The shape of a message lives in the app's code | The shape is written down, with every version, in one place both teams can read |
| A breaking change is found by the dashboard | A breaking change is refused before a single message is sent |
| A message that is valid in shape and wrong in meaning is counted | A rule both teams agreed on catches it, and the message is set aside with the reason |
| Who releases first is decided by luck | The order is a rule: the reader first, then the writer |

## 5. Business rules

| Rule | Decision |
|---|---|
| A safe change | A new field with a default value. Old messages can still be read by new readers |
| A breaking change | Adding a field with no default, renaming a field, or changing its type to one Avro cannot promote. It is refused. Removing a field is allowed under backward compatibility: it breaks only readers that still expect it, which is why the readers are released first |
| The amount | A decimal number of dollars with exactly two places, such as `18.40`. Written in the data contract |
| A message in no known shape, or against the contract | Set aside in the dead-letter queue, with the reason. Never counted as it is |
| Release order | The readers are released before the writer, so every reader already knows the new version when the first message in it arrives |

## 6. What this milestone must deliver

1. Every message written in a declared shape, a schema, with its versions kept in a schema registry.
2. The new field of 12:30 accepted, and both old and new readers still right: lost **0**, counted twice **0**, for the whole day, with readers that know only version 1 and with readers that read version 2.
3. The rename of 12:35 refused by the registry before any message is sent: never counted **0**, where milestone 3 had **472**.
4. Amounts in cents caught by the data contract: wrong amounts on the dashboard **0**, where milestone 3 had 115 wrong cells. Set aside with the reason, fixed, sent again, and counted once.
5. The price, measured: one more container, its memory, and what the encoding does to message size and speed.
6. The fourth row of the scorecard, with every number measured, except the cloud price, which is marked as an estimate.

## 7. Scope

**Out of scope:**

| Not yet | Arrives in |
|---|---|
| A payment in the minute it happened | Milestone 5 |
| A contract enforced by the registry itself (Confluent's data contract rules) | Not in this project: those rules belong to Confluent's paid editions. Here the rule is code, in a contract file both teams read |

## 8. Success criteria

- On a quiet day with both releases: lost **0**, counted twice **0**, wrong amounts **0**. Wrong minute stays **5**, until milestone 5.
- The new field: accepted by the registry, and a reader that knows only the first version still reads every message.
- The rename: refused by the registry. The release is stopped. Never counted **0**.
- Cents in `amount`: every such message set aside with its reason. No wrong amount reaches the dashboard. After the fixed messages are sent again: lost **0**.

## 9. Assumptions

- All data is fictional and generated.
- The stream is milestone 3's, with the two app releases switched on.
- Everything runs on one laptop, in Docker: milestone 3's containers and a schema registry.
