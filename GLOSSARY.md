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

## Milestones 2 to 7

Not built yet. Each milestone adds its own words here when it is built, never before.
