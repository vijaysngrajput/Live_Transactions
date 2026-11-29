# Glossary

The working words of streaming, in the order this project teaches them.

A word enters this list in the milestone that teaches it, not before. Each entry has:

- the word, and its meaning in one or two short sentences
- the notebook where you meet it on Marigold Pay's own transactions
- a line you can say in an interview, with the example from this project

You are not given a word first. You meet the fault, you see the number go wrong, you fix it, and then you are given the word for what you did.

If two tools use different words for one idea, this project picks one and keeps to it. The other word is named in the entry.

For the full theory of each word, read the chapters of the [D8Loop Data Pipeline knowledge base](https://www.d8loop.com/modules/knowledge-corner/data-pipeline).

## Milestone 1: Two scripts, and what they lose

| Word | Meaning | Taught in | Say it in an interview |
|---|---|---|---|
| **Event** | A record of one thing that happened, at one moment. It is never changed afterwards. | Milestone 1, notebook 1 | "An event is an immutable record of something that happened. In my project every tap of a phone was one event: a payment with its wallet, its amount, the time it happened and the time the phone sent it." |
| **Stream** | Events that keep arriving, one after another, with no last one. | Milestone 1, notebook 1 | "A stream is an unbounded sequence of events. Marigold Pay's phones sent 1,561 in one lunchtime, and a real system never knows which one is the last. So the program that reads them has no end either." |
| **Batch and streaming** | Batch waits until the data is complete, then processes all of it. Streaming processes each event as it arrives. | Milestone 1, notebook 2 | "Batch processes a bounded set, streaming processes events as they arrive. I added up the lunchtime in batch first: right, and 40 minutes late for the minute I cared about. Streaming gave the same number within a second, and I paid for it in failure handling." |
| **Producer** | A program that sends events. Here it is the sender, which plays the phones. | Milestone 1, notebook 3 | "The producer writes events and does not care who reads them. Mine was a sender script that played a fixed stream of payments, first straight to the reader and then into a log." |
| **Consumer** | A program that reads events and does something with them. Here it is the reader. | Milestone 1, notebook 3 | "The consumer reads events and processes them. Mine added each payment to two tables, money per minute and wallet balance, in one database transaction." |
| **Long-running process** | A program with no last line. It runs until somebody stops it, or until it crashes. | Milestone 1, notebook 4 | "A stream processor is a long-running process, so I design for it being stopped. I stopped my consumer for ten seconds on purpose, and four transactions were lost with no error anywhere." |
| **Buffer** | A place where events wait between two programs, so that one can stop and the other loses nothing. | Milestone 1, notebook 5 | "With nothing between producer and consumer, the consumer must never stop. I put a file between them as a buffer. The same ten seconds of downtime then lost nothing, because the events waited." |
| **Log** | A file that is only added to at the end. Reading takes nothing away, so it can be read again from any place. | Milestone 1, notebook 5 | "A log is append-only and ordered, and readers do not consume it. I built one as a plain file before I used Kafka. Because reading removed nothing, a restarted reader could come back, and a replay was possible." |
| **Offset** | A reader's place in a log: how far it has read. | Milestone 1, notebook 6 | "An offset is the consumer's position in the log, and the consumer stores it, not the log. My reader restarted once without a saved offset, read the file from the top, and counted 751 transactions twice." |
| **At-least-once** | No event is lost, and an event can be counted twice. The reader counts first, then saves its place. | Milestone 1, notebook 7 | "At-least-once means process, then commit the offset. A crash between the two replays the event. In my drill three crashes counted three transactions twice, and one wallet went to minus $4.96." |
| **At-most-once** | No event is counted twice, and an event can be lost. The reader saves its place first, then counts. | Milestone 1, notebook 7 | "At-most-once means commit the offset, then process. A crash between the two skips the event for ever. The same three crashes lost three transactions. Swapping the two lines only chooses the fault." |

Kafka uses the same words for all eleven. Kinesis calls an offset a sequence number. The comparison page will set the two side by side.

## Milestone 2: Kafka, one log and many readers

| Word | Meaning | Taught in | Say it in an interview |
|---|---|---|---|
| **Broker** | One Kafka server. It keeps partitions on its disk, and answers senders and readers. | Milestone 2, notebook 1 | "A broker is one Kafka server. I ran two, with no ZooKeeper: one of them was also the controller, which decides which broker leads which partition." |
| **Topic** | A named stream of messages in Kafka. Here it is `transactions`. | Milestone 2, notebook 1 | "A topic is a named, append-only log. I had built the same thing as a file in the milestone before, so the only new idea was that the brokers keep it, and many readers can reach it." |
| **Partition** | One of the logs a topic is split into. Order is kept inside a partition, and nowhere else. | Milestone 2, notebook 2 | "A topic is split into partitions so that several consumers can share the work. Kafka guarantees order inside a partition only. Mine had three, so three readers could each take one." |
| **Key** | A value sent with a message. The same key always goes to the same partition. | Milestone 2, notebook 3 | "I pick the key by asking which messages must stay in order. For a wallet app that is the wallet. With no key, 99 of 120 wallets were seen below zero in my drill, because a payment was read before its top-up. With the wallet as the key it was zero." |
| **Consumer group** | Readers with the same group name. Kafka gives each partition to one reader of the group. | Milestone 2, notebook 4 | "Consumers with the same group id share a topic: each partition is owned by exactly one of them. Another team uses another group id and gets every message too, from its own offsets." |
| **Rebalance** | Kafka hands the partitions out again, because a reader joined, left or died. | Milestone 2, notebook 4 | "A rebalance reassigns partitions when the group changes. It keeps the group alive, and it replays work: when a second reader joined mine, 12 messages that were counted and not committed were counted again." |
| **Commit** | A reader tells Kafka how far it has counted. After a restart, reading starts from the last commit. | Milestone 2, notebook 5 | "I commit offsets by hand, after processing, and only the offsets I have processed, not what the client has fetched. I committed every 50 messages for speed, so a crash replayed up to 49." |
| **Lag** | The number of messages in a partition that a group has not committed yet. | Milestone 2, notebook 5 | "Lag is the log end offset minus the committed offset, per partition. It is the first number I look at. When one of my partitions stopped on a broken message, its lag grew while the other two stayed at zero." |
| **Replication** | Every partition is kept on more than one broker. One copy is the leader, and the others follow. | Milestone 2, notebook 6 | "Each partition has a leader and followers on other brokers. I stopped one of my two brokers while the stream was playing: the other took over every partition, and nothing was lost." |
| **Acks** | What the sender waits for before it calls a message sent: nothing, the leader, or every copy that is in step. | Milestone 2, notebook 6 | "With acks=all the producer waits for the in-sync replicas, and min.insync.replicas says how many that is at least. With a minimum of two and one broker down, my producer was refused. For money that is what I want: no message with one copy only." |
| **Retention** | The rule for how long a topic keeps its messages: by age, by size, or for ever. | Milestone 2, notebook 7 | "Retention deletes old segments by time or size, and Kafka judges age by the message's own timestamp. A consumer that is behind by more than the retention time loses data without any error, so I alert on lag well before that." |
| **Compaction** | A topic that keeps only the newest message of every key. | Milestone 2, notebook 7 | "A compacted topic keeps the latest record per key, so it holds state, not events. I use time retention for payments, where every event counts, and compaction for things like the current balance per wallet." |
| **Batching** | The sender collects messages for a few milliseconds and sends them together, often compressed. | Milestone 2, notebook 7 | "The producer batches with linger.ms and can compress each batch. Waiting 20 milliseconds raised my throughput many times over. The price is that every message is up to 20 milliseconds older." |

Kinesis has other names for some of these: a topic is a stream, a partition is a shard, an offset is a sequence number, and the key is a partition key. The comparison page will set the two side by side.

## Milestone 3: Every transaction counted once

| Word | Meaning | Taught in | Say it in an interview |
|---|---|---|---|
| **Delivery guarantee** | What a crash costs: at most once loses, at least once counts again, exactly once does neither. | Milestone 3, notebook 1 | "There are three delivery guarantees, and the order of two writes picks between the first two. On the same crash drill, committing before counting lost three transactions, and counting before committing doubled sixty-three." |
| **Idempotent consumer** | A reader for which the same message twice changes nothing. | Milestone 3, notebook 2 | "My consumer is idempotent: it inserts the transaction id and applies the change in one database transaction, so a message delivered again after a crash or a rebalance is a no-op." |
| **Dedup key** | The field that says two messages are the same transaction. Here: transaction_id. | Milestone 3, notebook 2 | "The dedup key must be made where the event is born, not where it is read. Our phones make the transaction id, so the app's own retry carries the same key and is caught." |
| **Retry with backoff** | Try again after a wait that grows each time, up to a cap, and give up after a limit. | Milestone 3, notebook 3 | "I retry only transient errors, with exponential backoff, jitter, a cap and an overall limit. In my drill Postgres was down for twenty seconds, and nothing was lost or doubled, with no manual restart." |
| **Poison message** | A message that fails the same way every time. Trying again cannot help. | Milestone 3, notebook 4 | "A poison message is not retried, because the same bytes fail the same way. In my Kafka milestone one truncated message froze a partition and left 254 transactions uncounted." |
| **Dead-letter queue** | A second topic where a message that can never be counted is set aside, with its reason. | Milestone 3, notebook 4 | "My consumer sends a poison message to a dead-letter topic with the original bytes and the reason, partition and offset in headers, waits for the broker's ack, and moves on. One bad message then costs one message, not a partition." |
| **Replay** | Sending a fixed message back to the main topic, to be counted like any other. | Milestone 3, notebook 5 | "Replay goes through the normal topic, and it is safe because the consumer is idempotent: my fixed message was replayed twice and counted once. I keep the dead-letter queue as an audit trail." |
| **Idempotent producer** | A sender whose own retries the broker keeps once, by a sender id and a number per message. | Milestone 3, notebook 6 | "The idempotent producer makes the broker drop a resend from the same producer session. It covers producer retries only, so the app's own resend and consumer replays still need the idempotent consumer." |
| **Kafka transaction** | Messages written and offsets committed together, or not at all. It covers Kafka only. | Milestone 3, notebook 7 | "For a Kafka-to-Kafka job I send the consumer offsets inside the producer's transaction and read with read_committed. My sink was Postgres, which a Kafka transaction cannot cover, so there I made the write idempotent instead." |
| **Exactly once** | An effect, not a delivery: a message may arrive again, and changes the store once. | Milestone 3, notebook 1 | "Exactly once is an effect, not a delivery guarantee. After three crashes my readers met sixty-three messages again, and counted none of them twice." |

## Milestone 4: The message changes shape

| Word | Meaning | Taught in | Say it in an interview |
|---|---|---|---|
| **Schema** | The written shape of a message: its fields, their types, and a default for a field that may be missing. | Milestone 4, notebook 1 | "A schema is the contract for a message's shape. I wrote ours in Avro, and kept every version in a registry, so a reader never had to guess what the app had sent." |
| **Serialisation format** | How a message is turned into bytes. JSON carries field names. Avro carries only values, and needs the schema to be read. | Milestone 4, notebook 1 | "Avro writes only the values and puts the schema id in front, so my messages went from 223 bytes in JSON to 92. The price is that nothing can read a message without the registry." |
| **Schema registry** | A service that keeps every version of a schema, and refuses a new version that breaks the rule. | Milestone 4, notebook 2 | "The schema registry keeps every version under a subject and checks each new one against the compatibility rule. When our app team renamed the amount field, the registry refused it before a single message was sent." |
| **Schema evolution** | Changing the shape of a message over time, version by version, without breaking the readers. | Milestone 4, notebook 2 | "Schema evolution is changing a message version by version. The safe moves are adding a field with a default and removing an optional one. A rename is a remove plus an add, and breaks readers." |
| **Compatibility** | The rule for a new version. Backward: it reads older messages. Forward: older readers read it. Full: both. | Milestone 4, notebook 3 | "Backward compatibility means the new schema can read old data, so consumers upgrade first. Forward means old consumers can read new data, so producers can go first. Full is both." |
| **Default value** | The value a reader uses for a field the message does not have. It makes a new field safe. | Milestone 4, notebook 3 | "A default is what makes a new field backward compatible: an old message lacks it, and the reader fills it in. Without one, the registry refused the change." |
| **Breaking change** | A change after which some reader cannot read some message: a field renamed, removed with no default, or given a new type. | Milestone 4, notebook 3 | "Without a registry, a rename of amount meant 472 transactions set aside and never counted in my drill. With one, the change was refused at release time." |
| **Data contract** | The written agreement between the team that writes a message and the teams that read it: the schema, and rules about what values mean. | Milestone 4, notebook 5 | "A schema checks shape, not meaning: amounts in cents were still valid text, and every check was green with 115 wrong cells on the dashboard. A contract rule, dollars with two places, caught every one." |
| **Release order** | Who ships first. Under backward compatibility, the readers, so they know a version before its first message arrives. | Milestone 4, notebook 4 | "Compatibility decides release order. Under backward, I release the consumers first, so they know the new schema before the first message written with it arrives." |

## Milestone 5: Time

| Word | Meaning | Taught in | Say it in an interview |
|---|---|---|---|
| **Event time** | When the event happened, by the clock of the phone that made it. | Milestone 5, notebook 1 | "Every event carries when it happened, and we count by that, not by arrival. A phone four minutes offline then lands in its own minute instead of making a fake spike." |
| **Processing time** | When the pipeline sees the event. Later than event time, and by a different amount each time. | Milestone 5, notebook 1 | "Processing time is when the pipeline sees an event. It's fine for measuring freshness, but aggregating on it puts late events in the wrong window." |
| **Window** | A group of events by event time. Tumbling: fixed size, no overlap. Sliding: fixed size, overlapping. Session: closed by a gap. | Milestone 5, notebook 2 | "Tumbling for money per minute, sliding for 'more than $150 in any five minutes', session for a visit closed by a gap. All on event time." |
| **Watermark** | The job's rule for how long to wait: the latest event time seen, less a delay. Five minutes here. | Milestone 5, notebook 3 | "The watermark is the latest event time seen minus a delay, five minutes for us. It's the trade between how final a number is and how much late data you drop." |
| **Late event** | An event older than the watermark when it arrives. Spark drops it. | Milestone 5, notebook 3 | "An event older than the watermark. Spark drops it silently, so we counted those as lost on every page, and one phone two hours ahead showed us how a bad clock can make everything late." |
| **State** | What a stream job remembers between batches: here, the ids it has seen and the sums so far. | Milestone 5, notebook 5 | "The job keeps the ids it has seen and the running sums in state, so there's no lookup to the database per transaction. The ids and the minutes are forgotten once the watermark passes them; one row per wallet is kept for good." |
| **Checkpoint** | The offsets a job will read, saved before each batch, and its state, saved after it, so that a new job can carry on. | Milestone 5, notebook 5 | "Around every micro-batch Spark writes to object storage: the offsets before it, the state and a commit after it. We stopped the job mid-stream and a fresh process carried on with zero double counts." |
| **Micro-batch** | Everything that arrived since the last trigger, read, counted and written together. | Milestone 5, notebook 6 | "Structured Streaming reads everything since the last trigger as one small batch. Simple and fast with a backlog, but every number can be up to a trigger old, plus the batch's own time." |
| **Output mode** | What a batch writes. Update: every row that changed. Append: a window once, when it is final. | Milestone 5, notebook 3 | "Update writes changed rows every batch, so it's fresh but rows can change after they're shown. Append writes a window once, after the watermark passes it." |
| **Idempotent write** | A write that changes nothing when it is done twice. Here, each row is set to its total. | Milestone 5, notebook 6 | "A batch can be replayed after a crash, so our sink sets each row to its total instead of adding. We crashed a write half way and nothing was counted twice." |
| **Stream-to-table join** | Adding what a table knows to every event of a stream, such as a shop's name to a payment. | Milestone 5, notebook 7 | "We enrich each payment with its merchant by joining the stream to a small static table, broadcast to every executor. Spark evaluates the static side again in every micro-batch, so a table read from files or a database is re-read unless it is cached." |

## Milestone 6: The same job in Apache Flink

| Word | Meaning | Taught in | Say it in an interview |
|---|---|---|---|
| **One event at a time** | Each event goes through the job as it arrives, with no batch to wait for. A number is as old as the slowest step. | Milestone 6, notebook 1 | "Flink hands each event from operator to operator as it arrives, with no micro-batch, so our number went from seconds old to well under a second." |
| **Keyed state** | State kept per key, such as per wallet, in the task that owns the key. Flink moves every event to the task of its key. | Milestone 6, notebook 4 | "We key by wallet first; the wallet's state holds its balance, the ids it has seen and a held payment, in the task slot that owns that wallet." |
| **Timer** | A call-back a keyed function asks for: at a time on the computer's clock, or when the watermark passes a moment. | Milestone 6, notebook 4 | "A payment that would overdraw registers a five-second timer; if the top-up arrives first we apply both in order, otherwise the timer releases the payment." |
| **Watermark per partition** | Each source task keeps its own watermark. An operator that reads several takes the lowest, so one partition cannot move time for the others. | Milestone 6, notebook 2 | "Each Kafka partition has its own watermark and the job takes the minimum, so one phone with a clock two hours ahead moved only its own partition and we lost nothing." |
| **Idle partition** | A partition with nothing for a while. Flink stops waiting for it, so the watermark can move on. | Milestone 6, notebook 2 | "Taking the minimum means a quiet partition stalls every minute; with idleness after five minutes the others move time on, and what it sends later is late and kept." |
| **Side output** | A second output of an operator, for records that need another road, such as late events. | Milestone 6, notebook 3 | "Late events and corrected clocks go to side outputs, so they are counted and visible instead of silently dropped." |
| **Allowed lateness** | How long a minute's totals are kept after the watermark has passed the minute, so that a late payment can still be added to it. Two hours here; a payment later than that is recorded, and not counted. | Milestone 6, notebook 3 | "We keep each minute's totals until the watermark is two hours past the minute, so a payment forty minutes late still updates its own minute; a timer then clears the state, and anything later still is recorded on a side output instead of silently dropped." |
| **Savepoint** | A checkpoint taken by hand, to stop a job and start a new version where the old one stopped. | Milestone 6, notebook 5 | "Before a deployment we stop the job with a savepoint and start the new version from it; we even restarted with a different parallelism, with zero lost and zero double counts." |
| **Task slot** | A share of a TaskManager that runs one parallel copy of the job's operators. | Milestone 6, notebook 1 | "Our TaskManager has three slots, one per partition; each slot runs one parallel copy of the whole operator chain." |
| **Parallelism** | How many parallel copies of each operator run. Here three: one per partition. | Milestone 6, notebook 1 | "Parallelism three matches our three partitions; from a savepoint we rescaled to two, and Flink redistributed the keyed state by key group." |
| **Backpressure** | A slow operator makes the ones before it wait. Flink shows it on its screen, task by task. | Milestone 6, notebook 5 | "Flink measures per step how busy it is and how long it waits on the next. In our job every Python step was busy all the time and none waited: the limit was the Python functions and the per-event writes, which the backlog measurement confirmed." |

## Milestone 7

Not built yet. It adds its own words here when it is built, never before.
