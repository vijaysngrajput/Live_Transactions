# HLD: Milestone 4, the message changes shape

**Status:** Final; built
**Satisfies:** [BRD](BRD.md)

> **What this document is.** A high-level design (HLD) names the parts of the system, what each part does, and how data moves between them. Read it after the [BRD](BRD.md). The [LLD](LLD.md) then gives the exact detail.

## 1. The pipeline diagram

The same five places. The sender and the readers change, and the second side strip, the schema registry, is lit.

### Where milestone 3 left it

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b><br/>❌ any shape of JSON"]:::fault --> T["Transport<br/><b>Kafka</b>"]
    T --> R["Processor<br/><b>three readers</b><br/>❌ guess the shape"]:::fault
    R --> S[("Store<br/><b>Postgres</b>")] --> D["Dashboard<br/><b>Grafana</b>"]
    classDef fault fill:#f6e1dc,stroke:#a23b2a
```

### Where this milestone leaves it

```mermaid
flowchart LR
    P["Phones<br/><b>sender</b><br/>Avro, a registered schema"]:::changed --> T["Transport<br/><b>Kafka</b>"]
    T --> R["Processor<br/><b>three readers</b><br/>the schema by its id, the contract"]:::changed
    R --> S[("Store<br/><b>Postgres</b>")] --> D["Dashboard<br/><b>Grafana</b>"]
    P -. "register a new version" .-> G["Schema registry<br/><b>every version, and the rule</b>"]:::changed
    R -. "fetch the version by its id" .-> G
    R -. "no known schema, or against the contract" .-> Q["Dead-letter queue"]
    classDef changed fill:#dcefe9,stroke:#0f6b5c
```

## 2. A schema, and where it lives

A **schema** is the written shape of a message: its fields, their types, and a default for each field that may be missing. Here it is written in **Avro**, a binary format: the message carries no field names, only values, so a reader needs the schema to read it.

The **schema registry** keeps every version of the schema under one name, the *subject*. A message starts with a small header: the id of the schema it was written with. A reader fetches that version from the registry once, and keeps it.

## 3. Compatibility: which change is allowed

| Rule | A new version must | Who must release first |
|---|---|---|
| **Backward** (this project) | Read every message written in the version before it. (`backward_transitive` checks every older version) | The readers |
| Forward | Be readable by readers that know only older versions | The writer |
| Full | Both | Either |

Under **backward**, the registry refuses a new version that could not read the messages of the version before it. A new field with a default passes: old messages lack it, and the default fills in. Renaming a field without a default fails: old messages have no `amount_cents`.

## 4. The data contract

A schema checks shape and type. It cannot tell "18.40" from "1840": both are text. The **data contract** is the written agreement between the app team and the data team, of which the schema is one part. Its rules say what a value means. Here: `amount` is a decimal number of dollars with exactly two places, above zero.

The reader checks every message against the contract. A message that breaks it goes to the dead-letter queue with the rule it broke. Milestone 3's replay sends it again once fixed, and it is counted once.

## 5. The parts

| Part | Changes in this milestone |
|---|---|
| Sender | Writes Avro with a registered schema. A release registers its new version first, and stops if the registry refuses |
| Schema registry | New container. Keeps every version, refuses an incompatible one |
| Readers | Read the schema id, fetch the version, check the contract. No known schema, or against the contract: set aside with the reason |
| Kafka, store, dashboard | Unchanged |

## 6. Key design decisions

| Decision | Why | What we give up |
|---|---|---|
| Avro | The format interviewers name with a registry. Small messages | A message cannot be read without the registry |
| Backward compatibility | Readers are ours, and released first | The writer waits for the readers |
| The contract in code, not in the registry | Contract rules in the registry need a paid edition | Two places to read: the schema and the contract file |
| Confluent Schema Registry | The one interviewers name | Its licence is not open source. Apicurio is the open choice |

## 7. What this design costs

| Cost | Measured on the scorecard |
|---|---|
| One more container | Its memory |
| Encoding and decoding | Transactions a second, against milestone 3 |
| Message size | Bytes per message, Avro against JSON |
| A release needs an order | Not a number: a rule |

## 8. Risks

| Risk | What we do |
|---|---|
| The registry is down | A reader keeps every schema it has fetched. A message with an id it has not fetched yet stops the reader with a reason: it is never set aside as "no known schema" while the registry cannot be asked. A sender cannot start or release: it stops with an error until the registry is back |
| A change passes the schema and breaks the meaning | The contract catches the case planted here. The README says plainly that no rule catches every meaning |
