# HLD: Milestone 1, Two scripts, and what they lose

**Status:** Final; built
**Satisfies:** [BRD](BRD.md)

> **What this document is.** A high-level design (HLD) names the parts of the system, what each part does, and how data moves between them. It gives no exact columns or functions. Read it after the [BRD](BRD.md). The [LLD](LLD.md) then gives the exact detail.

## 1. The pipeline diagram

Every milestone of this project draws the same five boxes in the same places. Only what is inside a box changes.

| Box | Its job | In this milestone |
|---|---|---|
| **Phones** | Send one message per transaction | The transaction generator, and `sender`. Given |
| **Transport** | Carries the messages | Nothing at first. Then a file |
| **Processor** | Adds up | `reader`: a plain Python program |
| **Store** | Serves the numbers | SQLite: a database in one file |
| **Dashboard** | Shows the numbers | A printed table, the compare script, and the live page |

Four side strips are drawn under the boxes. They are lit when a later milestone adds them: the dead-letter queue, the schema registry, state and checkpoints, monitoring. None exists yet.

### Where this milestone starts: two scripts, nothing between them

The fault is marked on the box where it happens.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>"] --> T["Transport<br/><b>nothing</b><br/>❌ a message sent while<br/>the reader is down is gone"]:::fault
    T --> R["Processor<br/><b>reader</b>"] --> S[("Store<br/><b>SQLite</b>")] --> D["Dashboard<br/><b>a printed table</b>"]
    subgraph SIDE["Side strips: none yet"]
        direction LR
        Q["Dead-letter queue"]:::notyet ~~~ G["Schema registry"]:::notyet ~~~ C["State and checkpoints"]:::notyet ~~~ M["Monitoring"]:::notyet
    end
    classDef fault fill:#f6e1dc,stroke:#a23b2a,stroke-width:2px,color:#1d2327
    classDef changed fill:#dcefe9,stroke:#0f6b5c,stroke-width:2px,color:#1d2327
    classDef notyet fill:none,stroke:#9aa4ab,stroke-dasharray:4 3
```

### Where this milestone ends: a file between them

The changed box is highlighted.

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b>"] --> T["Transport<br/><b>a file: events.log</b><br/>✅ keeps every message"]:::changed
    T --> R["Processor<br/><b>reader</b><br/>remembers its place"]:::changed --> S[("Store<br/><b>SQLite</b>")] --> D["Dashboard<br/><b>a printed table</b>"]
    subgraph SIDE["Side strips: none yet"]
        direction LR
        Q["Dead-letter queue"]:::notyet ~~~ G["Schema registry"]:::notyet ~~~ C["State and checkpoints"]:::notyet ~~~ M["Monitoring"]:::notyet
    end
    classDef fault fill:#f6e1dc,stroke:#a23b2a,stroke-width:2px,color:#1d2327
    classDef changed fill:#dcefe9,stroke:#0f6b5c,stroke-width:2px,color:#1d2327
    classDef notyet fill:none,stroke:#9aa4ab,stroke-dasharray:4 3
```

## 2. Step one: the sender hands each message to the reader

The sender takes the next transaction and hands it straight to the reader. The reader adds it to the two tables. Then it waits for the next one.

Both programs have no last line. A stream never ends, so they run until somebody stops them. That is new if you have only written programs that start, do their work, and finish.

```mermaid
sequenceDiagram
    autonumber
    participant P as Sender
    participant R as Reader
    participant S as Store
    P->>R: a payment of $2.52
    R->>S: add it to the minute, and to the wallet
    Note over R: the reader is stopped
    P--xR: a payment of $5.63
    Note over P: nobody is listening. The sender has<br/>nowhere to put it. It is gone
    Note over R: the reader is started again
    P->>R: the next payment
    R->>S: add it. Nobody knows that one is missing
```

**The fault.** The sender can only give a message to a reader that is running. It keeps nothing. Ten seconds without a reader are ten seconds of lost transactions.

## 3. Step two: a file between them

Fix it the way anyone would. The sender writes every message at the end of a file. The reader follows the file.

Now the two programs do not need each other. The sender can write while the reader is down. The reader reads what it missed when it comes back.

Two rules make the file work:

1. A line is only ever **added at the end**. Nothing is changed, and nothing is removed.
2. Reading takes nothing away. The reader only **remembers how far it has read**.

A file used this way is called a **log**. The reader's place in it is called an **offset**.

## 4. Step three: the reader must remember its place

A reader that starts again must know where it stopped. So it saves its place in a second small file.

For every transaction the reader now does **two things**:

- it counts the transaction: a write to the store
- it saves its place: a write to the place file

They are two writes to two different files. They cannot happen at the same instant. One is first, and a crash can fall between them.

```mermaid
flowchart TB
    subgraph A["Count, then save the place"]
        direction TB
        A1["1 · count the payment"] --> AX{{"💥 crash"}} --> A2["2 · save the place<br/>never happens"]
        A2 --> A3["After the restart: the place is old.<br/>The payment is read again.<br/><b>Counted twice</b>"]
    end
    subgraph B["Save the place, then count"]
        direction TB
        B1["1 · save the place"] --> BX{{"💥 crash"}} --> B2["2 · count the payment<br/>never happens"]
        B2 --> B3["After the restart: the place is new.<br/>The payment is never read again.<br/><b>Lost</b>"]
    end
```

| The order | A crash between the two | Its name |
|---|---|---|
| Count, then save the place | The transaction is counted twice | **At-least-once** |
| Save the place, then count | The transaction is lost | **At-most-once** |

There are only two orders, and both are wrong. Moving the line does not fix it. It only chooses which fault you get.

This milestone ends on **count, then save the place**. A customer who added $50.00 and sees nothing is worse than a number that is too high. But "counted twice" is still wrong, and it stays wrong until milestone 3.

## 5. The parts

| Part | What it does | Does not do |
|---|---|---|
| **Sender** | Plays the fixed stream: hands each message to the reader, or adds it to the file | Know if anybody read it |
| **Events file** | Keeps every message, in the order it was sent | Change or remove a line |
| **Reader** | Reads each message, counts it, saves its place | Ask if it has seen a transaction before |
| **Place file** | Holds one number: how far the reader has read | |
| **Store** | Holds the two tables. One transaction changes both tables together, or neither | Know which transactions it has counted |
| **Compare script** | Holds the two tables against the answer key. Given | Use any code of the pipeline |

## 6. Key design decisions

| Decision | Reason |
|---|---|
| Plain Python, no Docker, no Kafka | You must see the problem before a tool solves it. In milestone 2, Kafka is this file, made safe and shared |
| The store is SQLite | The first two minutes must work on any laptop. Postgres arrives with Docker in milestone 2 |
| A drill happens at a moment of the **stream**, not of your clock | The reader stops at 12:20:00 of the stream. So everybody loses the same 4 transactions, at any playing speed |
| A drill makes the reader crash at a known transaction | A real crash picks its own moment. You would wait a long time for one to fall exactly between two lines |
| The reader saves its place for every transaction | Easy to read and easy to count. It is slow, and the scorecard says how slow. Saving less often is a subject of milestone 2 |
| The reader uses the minute a message reached us | It is the simplest thing, and it is wrong for a phone that was offline. Milestone 5 is about that |
| The place is a number of bytes | The reader can jump straight to it. Kafka uses a message number. The idea is the same |
| Two tables are changed in one database transaction | One table must never be ahead of the other. This is not the fault we study here |

What was not chosen:

| Not chosen | Why |
|---|---|
| A queue in memory inside the sender | It is lost when the sender stops. It moves the fault to another program |
| The reader deletes each line after reading it | Then a second reader, or a replay, is impossible. A log is never eaten |
| Saving the place only when the reader stops | A crash is exactly the case where the reader does not get to stop tidily |
| Putting the place inside the store, with the count | That is the real fix. It is milestone 3, and it needs one more idea first |

## 7. What this design costs

| Cost | What happens | Fixed in |
|---|---|---|
| A crash counts a transaction twice | Three crashes: three transactions counted twice. One wallet goes below zero | Milestone 3 |
| One file on one disk | If the disk dies, the events die | Milestone 2 |
| One reader | A second reader would count every line again. It cannot be made faster | Milestone 2 |
| Nobody else can use the events | A second team would need their own copy and their own place | Milestone 2 |
| The file only grows | Nothing ever deletes old events | Milestone 2 |
| The minute is the minute of arrival | Five payments from two offline phones are in the wrong minute | Milestones 5 and 6 |

## 8. Technology

Python 3.12 and its standard library: `json`, `sqlite3`, `socket`. pandas in the notebooks, pytest for the tests. Nothing else. No Docker.

The fixed stream comes from the shared [`generator/`](../../../generator/) folder. The compare script is in [`compare/`](../../../compare/), and the drills are in [`drills/`](../../../drills/). They are given, and every milestone uses the same ones.

## 9. Risks

| Risk | Handling |
|---|---|
| The numbers differ from one computer to the next | Runs for "correct" use the stream's own clock, not the computer's. A test plays the stream twice and compares the tables |
| A learner thinks the drill's crash is faked | The same reader also runs as a real program, and a test stops that program with a real crash between its two lines |
| The compare script counts wrongly | It has its own tests, which build tables with a known number of lost and doubled transactions |
| A reader with basic English meets many new words | A word is given after its fault is seen. Eleven words, one or two per notebook |
