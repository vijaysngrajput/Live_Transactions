"""What the comparison page takes from the documentation, not from a measurement.

Every row carries the page it came from, a short quote copied from that page word for word, and
the day it was read. A quote is the page's own words, so it keeps the page's spelling and units
(MB or MiB, "1000" or "1,000"). The plain columns beside it are this project's words.

Nothing here was measured. The numbers in LIMITS and PRICES are the AWS documentation's numbers,
and the page labels them that way. What the emulator did is measured by `measure` and kept in
results.json; page_data.py puts the two side by side.

    WORDS       the twelve rows of "The words, side by side"
    LIMITS      the limits of a real stream, from the AWS documentation
    PRICES      the prices in US-East, from the AWS pricing page
    NOT_SHOWN   what the emulator cannot show, and what this page did not test
    CARRIERS    the other carriers, in words only
    WORDS_NEW   the new words of the comparison page, the same as GLOSSARY.md's section
"""

READ_ON = "2026-11-30"

# The pages, by a short name. A row names its page by the full address, so it can be checked alone.
KAFKA_INTRO = "https://kafka.apache.org/44/getting-started/introduction/"
KAFKA_DESIGN = "https://kafka.apache.org/44/design/design/"
KAFKA_PRODUCER = "https://kafka.apache.org/44/configuration/producer-configs/"
KAFKA_TOPIC = "https://kafka.apache.org/44/configuration/topic-configs/"
KAFKA_DISTRIBUTION = "https://kafka.apache.org/44/implementation/distribution/"
KAFKA_OPERATIONS = "https://kafka.apache.org/44/operations/basic-kafka-operations/"
KAFKA_HARDWARE = "https://kafka.apache.org/44/operations/hardware-and-os/"
AWS_CONCEPTS = "https://docs.aws.amazon.com/streams/latest/dev/key-concepts.html"
AWS_QUOTAS = "https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html"
AWS_MODES = "https://docs.aws.amazon.com/streams/latest/dev/how-do-i-size-a-stream.html"
AWS_PRICING = "https://aws.amazon.com/kinesis/data-streams/pricing/"
AWS_PUT_RECORDS = "https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html"
AWS_UPDATE_SHARD_COUNT = "https://docs.aws.amazon.com/kinesis/latest/APIReference/API_UpdateShardCount.html"
AWS_LEASE_TABLE = "https://docs.aws.amazon.com/streams/latest/dev/kcl-dynamoDB.html"
AWS_RESHARDING = "https://docs.aws.amazon.com/streams/latest/dev/kinesis-using-sdk-java-resharding.html"
AWS_FAN_OUT = "https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html"
AWS_RETENTION = "https://docs.aws.amazon.com/streams/latest/dev/kinesis-extended-retention.html"
AWS_DUPLICATES = "https://docs.aws.amazon.com/streams/latest/dev/kinesis-record-processor-duplicates.html"
AWS_LARGE_RECORDS = "https://docs.aws.amazon.com/streams/latest/dev/large-records.html"


# 2. The words, side by side. Keys as the page-data block's "words" rows, plus the quotes.
WORDS = [
    {
        "idea": "The stream",
        "kafka": "Topic",
        "kinesis": "Stream",
        "kafka_url": KAFKA_INTRO,
        "kafka_quote": "Topics are partitioned, meaning a topic is spread over a number of “buckets” located on different Kafka brokers.",
        "kinesis_url": AWS_CONCEPTS,
        "kinesis_quote": "A Kinesis data stream is a set of shards.",
        "note": "",
        "read_on": READ_ON,
    },
    {
        "idea": "The unit of order and of parallel work",
        "kafka": "Partition",
        "kinesis": "Shard",
        "kafka_url": KAFKA_INTRO,
        "kafka_quote": "will always read that partition’s events in exactly the same order as they were written.",
        "kinesis_url": AWS_CONCEPTS,
        "kinesis_quote": "A shard is a uniquely identified sequence of data records in a stream.",
        "note": "One PutRecords call does not promise to keep the order of the records inside it. AWS says to use PutRecord, one record a call, when the order must hold.",
        "also": [
            {"url": AWS_PUT_RECORDS, "quote": "PutRecords doesn't guarantee the ordering of records."},
        ],
        "read_on": READ_ON,
    },
    {
        "idea": "A message's place",
        "kafka": "Offset",
        "kinesis": "Sequence number",
        "kafka_url": KAFKA_DESIGN,
        "kafka_quote": "the position of a consumer in each partition is just a single integer, the offset of the next message to consume.",
        "kinesis_url": AWS_CONCEPTS,
        "kinesis_quote": "Sequence numbers for the same partition key generally increase over time.",
        "note": "Kinesis gives the number when the record is written, and it is unique within the shard. The numbers generally grow over time, and they are not one after another, so a reader never works out the next one.",
        "read_on": READ_ON,
    },
    {
        "idea": "What picks the unit",
        "kafka": "Key",
        "kinesis": "Partition key",
        "kafka_url": KAFKA_PRODUCER,
        "kafka_quote": "If no partition is specified but a key is present, choose a partition based on a hash of the key",
        "kinesis_url": AWS_CONCEPTS,
        "kinesis_quote": "An MD5 hash function is used to map partition keys to 128-bit integer values",
        "note": "The Kafka producer hashes the key. Kinesis takes the MD5 of the partition key, and each shard owns a range of the results. A sender can also give an explicit hash key, which overrides the partition key.",
        "also": [
            {"url": AWS_PUT_RECORDS, "quote": "overrides the partition key to shard mapping"},
        ],
        "read_on": READ_ON,
    },
    {
        "idea": "Where a reader's place is kept",
        "kafka": "A topic inside Kafka, __consumer_offsets",
        "kinesis": "A lease table in DynamoDB, kept by the Kinesis Client Library",
        "kafka_url": KAFKA_DISTRIBUTION,
        "kafka_quote": "a special compacted Kafka topic named __consumer_offsets",
        "kinesis_url": AWS_LEASE_TABLE,
        "kinesis_quote": "checkpoint: The most recent checkpoint sequence number for the shard.",
        "note": "The lease table belongs to the reader's library, not to the Kinesis service. The library's version 3 keeps two more tables beside it. This page wrote a lease table of its own.",
        "also": [
            {"url": AWS_LEASE_TABLE, "quote": "KCL 3.x creates three DynamoDB tables by default to manage the metadata: lease table, worker metrics table, and coordinator state table."},
        ],
        "read_on": READ_ON,
    },
    {
        "idea": "More parallel work",
        "kafka": "Add partitions",
        "kinesis": "Split shards, or use on-demand mode",
        "kafka_url": KAFKA_OPERATIONS,
        "kafka_quote": "messages with the same key may be routed to different partitions after the expansion",
        "kinesis_url": AWS_RESHARDING,
        "kinesis_quote": "Splitting increases the number of shards in your stream and therefore increases the data capacity of the stream.",
        "note": "Splitting, merging and changing the shard count are for provisioned streams only.",
        "also": [
            {"url": AWS_UPDATE_SHARD_COUNT, "quote": "only supported for the data streams with the provisioned capacity mode."},
        ],
        "read_on": READ_ON,
    },
    {
        "idea": "Many readers",
        "kafka": "Consumer groups",
        "kinesis": "Shared reads, or enhanced fan-out",
        "kafka_url": KAFKA_DESIGN,
        "kafka_quote": "consumed by exactly one consumer within each subscribing consumer group at any given time",
        "kinesis_url": AWS_FAN_OUT,
        "kinesis_quote": "Each consumer registered to use enhanced fan-out receives its own read throughput per shard, up to 2 MB/sec, independently of other consumers.",
        "note": "Both now also read like a queue: Kafka has share groups, and Kinesis has queues, for on-demand streams only. This page uses neither.",
        "also": [
            {"url": KAFKA_DESIGN, "quote": "each share group consumes from that topic independently of the others"},
            {"url": AWS_CONCEPTS, "quote": "A queue delivers records from an On-demand stream to a queue consumer and tracks the delivery state of each record."},
        ],
        "read_on": READ_ON,
    },
    {
        "idea": "How long data is kept",
        "kafka": "Set per topic, with no time limit if set to -1",
        "kinesis": "24 hours at first, up to 365 days",
        "kafka_url": KAFKA_TOPIC,
        "kafka_quote": "If set to -1, no time limit is applied.",
        "kinesis_url": AWS_RETENTION,
        "kinesis_quote": "A Kinesis data stream stores records from 24 hours by default, up to 8760 hours (365 days).",
        "note": "",
        "read_on": READ_ON,
    },
    {
        "idea": "Keep only the last value per key",
        "kafka": "Compaction",
        "kinesis": "Not offered",
        "kafka_url": KAFKA_DESIGN,
        "kafka_quote": "Log compaction ensures that Kafka will always retain at least the last known value for each message key",
        "kinesis_url": AWS_PUT_RECORDS,
        "kinesis_quote": "After you write a record to a stream, you cannot modify that record or its order within the stream.",
        "note": "No AWS page says this in one sentence. Kinesis has no keep-the-last-value-per-key feature: a record stays until the retention period ends.",
        "read_on": READ_ON,
    },
    {
        "idea": "Write once, exactly",
        "kafka": "Idempotent producer, on by default, and transactions",
        "kinesis": "Not offered. The reader removes duplicates",
        "kafka_url": KAFKA_PRODUCER,
        "kafka_quote": "When set to 'true', the producer will ensure that exactly one copy of each message is written in the stream.",
        "kinesis_url": AWS_DUPLICATES,
        "kinesis_quote": "Applications that need strict guarantees should embed a primary key within the record to remove duplicates later when processing.",
        "note": "AWS names two causes of duplicates: the sender's retries and the reader's retries.",
        "also": [
            {"url": KAFKA_DESIGN, "quote": "send messages atomically to multiple topic partitions using transactions"},
        ],
        "read_on": READ_ON,
    },
    {
        "idea": "Who runs it",
        "kafka": "You, or a managed service",
        "kinesis": "AWS",
        "kafka_url": KAFKA_INTRO,
        "kafka_quote": "fully managed services offered by a variety of vendors",
        "kinesis_url": AWS_MODES,
        "kinesis_quote": "eliminates provisioning and managing servers, storage, or throughput",
        "note": "The Kinesis quote is about on-demand mode. In provisioned mode you still choose the number of shards.",
        "read_on": READ_ON,
    },
    {
        "idea": "What you pay for",
        "kafka": "Machines and disks, or a managed service's fees",
        "kinesis": "Shards per hour and data put in, or data in and out in on-demand mode",
        "kafka_url": KAFKA_HARDWARE,
        "kafka_quote": "In general disk throughput is the performance bottleneck, and more disks is better.",
        "kinesis_url": AWS_PRICING,
        "kinesis_quote": "You’re charged for each shard at an hourly rate.",
        "note": "Kinesis has three ways to pay: provisioned, On-demand Standard, which also charges per stream per hour, and On-demand Advantage, which has a minimum.",
        "read_on": READ_ON,
    },
]

# The design note names this list WORDS_SIDE_BY_SIDE. Both names point at the same rows.
WORDS_SIDE_BY_SIDE = WORDS


# 3. The limits of a real stream. Keys as the page-data block's "limits" rows, plus the quote.
# "emulator" is None where measure.py checks the same limit on the emulator; page_data.py fills it
# from results.json, using "measured_as". Elsewhere it says plainly that nothing was tested.
LIMITS = [
    {
        "limit": "Write, per shard",
        "value": "1 MB/s or 1,000 records/s",
        "url": AWS_CONCEPTS,
        "quote": "up to 1,000 records per second for writes, up to a maximum total data write rate of 1 MB per second",
        "emulator": None,
        "measured_as": "one_shard",
        "read_on": READ_ON,
    },
    {
        "limit": "Shared read, per shard",
        "value": "2 MB/s, for all shared readers together",
        "url": AWS_LARGE_RECORDS,
        "quote": "Individual shard throughput limit of 1 MB/s for writes, and 2 MB/s for reads remain unchanged",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "GetRecords calls, per shard",
        "value": "5 a second, each up to 10,000 records or 10 MB",
        "url": AWS_QUOTAS,
        "quote": "Each read transaction can provide up to 10,000 records with an upper quota of 10 MB per transaction.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "After a 10 MB read",
        "value": "calls in the next 5 seconds fail",
        "url": AWS_QUOTAS,
        "quote": "If a call to GetRecords returns 10 MB, subsequent calls made within the next 5 seconds throw an exception.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "Enhanced fan-out",
        "value": "2 MB/s per consumer per shard; 20 registered consumers a stream, 50 on On-demand Advantage; queues count toward the same limit",
        "url": AWS_QUOTAS,
        "quote": "up to 20 registered consumers on On-demand Standard and provisioned streams, and up to 50 on On-demand Advantage.",
        "note": "Another row of the same AWS page still says 20 consumers a stream. The 50 holds only in the Regions the enhanced fan-out page lists.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "One record",
        "value": "1 MiB by default; can be raised to 10 MiB per stream",
        "url": AWS_LARGE_RECORDS,
        "quote": "The default maximum record size for existing, and newly created streams is set to 1 MiB.",
        "emulator": None,
        "measured_as": "a record over 1 MiB",
        "read_on": READ_ON,
    },
    {
        "limit": "One PutRecords call",
        "value": "500 records, and 10 MiB for the whole call",
        "url": AWS_PUT_RECORDS,
        "quote": "Each PutRecords request can support up to 500 records.",
        "emulator": None,
        "measured_as": "501 records in one call",
        "read_on": READ_ON,
    },
    {
        "limit": "Partition key",
        "value": "256 characters",
        "url": AWS_CONCEPTS,
        "quote": "Partition keys are Unicode strings, with a maximum length limit of 256 characters for each key.",
        "emulator": None,
        "measured_as": "a 257-character key",
        "read_on": READ_ON,
    },
    {
        "limit": "Over the limit",
        "value": "the extra records fail with ProvisionedThroughputExceededException; in PutRecords the rest of the call still succeeds",
        "url": AWS_PUT_RECORDS,
        "quote": "The request rate for the stream is too high, or the requested data is too large for the available throughput.",
        "note": "A failed record in PutRecords carries an ErrorCode: ProvisionedThroughputExceededException or InternalFailure.",
        "emulator": None,
        "measured_as": "throttled",
        "read_on": READ_ON,
    },
    {
        "limit": "On-demand, a new stream",
        "value": "4 MB/s write and 8 MB/s read",
        "url": AWS_QUOTAS,
        "quote": "new data streams created with the On-demand capacity mode have 4 MB/s of write and 8 MB/s of read throughput.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "On-demand, a sudden rise",
        "value": "writes can be throttled above double the previous peak within 15 minutes",
        "url": AWS_MODES,
        "quote": "write throttling can occur if your traffic increases to more than double the previous peak within a 15-minute duration.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "On-demand, one partition key",
        "value": "still one shard's limit: 1 MB/s and 1,000 records/s",
        "url": AWS_MODES,
        "quote": "unless a single partition key exceeds a shard’s 1 MB/s throughput and 1000 records per second limits.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "On-demand, the most a stream takes",
        "value": "10 GB/s write and 20 GB/s read in US East (N. Virginia), US West (Oregon) and Europe (Ireland); 200 MB/s and 400 MB/s elsewhere unless raised",
        "url": AWS_QUOTAS,
        "quote": "data streams with the On-demand capacity mode scale up to 10 GB/s of write and 20 GB/s read throughput.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "Changing the shard count",
        "value": "by default at most 10 times in a rolling 24 hours, to at most double or at least half the shards",
        "url": AWS_UPDATE_SHARD_COUNT,
        "quote": "Scale more than ten times per rolling 24-hour period per stream",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
    {
        "limit": "Splitting and merging",
        "value": "one shard into two, or two into one, per call; provisioned streams only",
        "url": AWS_RESHARDING,
        "quote": "you cannot split into more than two shards in a single operation, and you cannot merge more than two shards in a single operation.",
        "emulator": None,
        "measured_as": "split-a-shard",
        "read_on": READ_ON,
    },
    {
        "limit": "Switching between on-demand and provisioned",
        "value": "twice in 24 hours",
        "url": AWS_QUOTAS,
        "quote": "you can switch between the On-demand and provisioned capacity modes twice within 24 hours.",
        "emulator": "not tested",
        "measured_as": None,
        "read_on": READ_ON,
    },
]


# 3. The prices. Keys as the page-data block's "prices" rows, plus the quote.
PRICES_NOTE = (
    "The AWS pricing page has no table of prices and no date. It gives worked examples, and says"
    " their prices are for US-East; it does not name the Region code. Each price here is copied"
    " from one of those examples."
)

PRICES = [
    {
        "item": "Provisioned: one shard, per hour",
        "price": "$0.015",
        "url": AWS_PRICING,
        "quote": "One shard costs $0.015 per hour",
        "read_on": READ_ON,
    },
    {
        "item": "Provisioned: a million PUT payload units of 25 KB",
        "price": "$0.014",
        "url": AWS_PRICING,
        "quote": "As 1 million PUT Payload Units cost $0.014",
        "read_on": READ_ON,
    },
    {
        "item": "Provisioned: data kept up to seven days, per shard, per hour",
        "price": "$0.020",
        "url": AWS_PRICING,
        "quote": "Extended data retention costs an extra $0.020 per shard hour.",
        "read_on": READ_ON,
    },
    {
        "item": "Provisioned: data kept beyond seven days, per GB a month",
        "price": "$0.023",
        "url": AWS_PRICING,
        "quote": "it costs an additional $0.023/GB-month for storage",
        "read_on": READ_ON,
    },
    {
        "item": "Provisioned: enhanced fan-out, per consumer, per shard, per hour",
        "price": "$0.015",
        "url": AWS_PRICING,
        "quote": "Enhanced fan-out costs an extra $0.015 per shard, and this cost is additive per data consumer.",
        "read_on": READ_ON,
    },
    {
        "item": "Provisioned: enhanced fan-out, per GB read",
        "price": "$0.013",
        "url": AWS_PRICING,
        "quote": "Since each GB costs $0.013, the total enhanced fan-out cost is $1.26",
        "read_on": READ_ON,
    },
    {
        "item": "On-demand Standard: per GB written",
        "price": "$0.08",
        "url": AWS_PRICING,
        "quote": "The price in US-East is $0.08 per GB of data ingested",
        "read_on": READ_ON,
    },
    {
        "item": "On-demand Standard: per GB read",
        "price": "$0.040",
        "url": AWS_PRICING,
        "quote": "The price in US-East is $0.040 per GB of data retrievals",
        "read_on": READ_ON,
    },
    {
        "item": "On-demand Standard: one stream, per hour",
        "price": "$0.040",
        "url": AWS_PRICING,
        "quote": "Per-stream charges = 30 * 24 * 0.040 (rate) = $28.80",
        "read_on": READ_ON,
    },
    {
        "item": "On-demand Advantage: per GB written",
        "price": "$0.032",
        "url": AWS_PRICING,
        "quote": "The price in US-East is $0.032 per GB of data ingested",
        "read_on": READ_ON,
    },
    {
        "item": "On-demand Advantage: per GB read",
        "price": "$0.016",
        "url": AWS_PRICING,
        "quote": "The price in US-East is $0.016 per GB of data retrievals",
        "read_on": READ_ON,
    },
    {
        "item": "On-demand Advantage: one stream, per hour",
        "price": "none",
        "url": AWS_PRICING,
        "quote": "There is no fixed stream-hour charge.",
        "read_on": READ_ON,
    },
    {
        "item": "On-demand Advantage: the least you pay for, across the account",
        "price": "25 MB/s written and 25 MB/s read",
        "url": AWS_PRICING,
        "quote": "a minimum charge of 25MB/s data ingested and 25MB/s data retrieved at the account level",
        "note": "The page on capacity modes writes 25 MiB/s for the same minimum.",
        "read_on": READ_ON,
    },
]


# 3. What the emulator cannot show, and what this page did not test.
NOT_SHOWN = [
    {
        "what": "Throttling and shard limits",
        "why": "These are taught from the AWS documentation. What the emulator did when one shard was pushed hard is measured on this page, and it is not what AWS does.",
        "url": AWS_PUT_RECORDS,
        "quote": "The request rate for the stream is too high, or the requested data is too large for the available throughput.",
        "read_on": READ_ON,
    },
    {
        "what": "Enhanced fan-out",
        "why": "Not tested. Every reader here asks for records with GetRecords and shares the shard's read limit.",
        "url": AWS_FAN_OUT,
        "quote": "Each consumer registered to use enhanced fan-out receives its own read throughput per shard, up to 2 MB/sec, independently of other consumers.",
        "read_on": READ_ON,
    },
    {
        "what": "The Kinesis Client Library itself",
        "why": "Not used. We wrote our own lease table in DynamoDB, the way the library keeps one. The library's other tables, and how it shares shards between readers, are not shown.",
        "url": AWS_LEASE_TABLE,
        "quote": "KCL 3.x creates three DynamoDB tables by default to manage the metadata: lease table, worker metrics table, and coordinator state table.",
        "read_on": READ_ON,
    },
    {
        "what": "On-demand mode",
        "why": "Not tested. Every stream here is provisioned, with a number of shards we chose.",
        "url": AWS_MODES,
        "quote": "write throttling can occur if your traffic increases to more than double the previous peak within a 15-minute duration.",
        "read_on": READ_ON,
    },
    {
        "what": "Retention running out",
        "why": "Not tested. A run lasts minutes, and a stream keeps its records for at least a day.",
        "url": AWS_RETENTION,
        "quote": "A Kinesis data stream stores records from 24 hours by default, up to 8760 hours (365 days).",
        "read_on": READ_ON,
    },
    {
        "what": "Who may read and write",
        "why": "Not tested. The emulator accepts any access key and secret, so nothing here shows who may read or write a stream.",
        "url": "https://github.com/vijaysngrajput/Live_Transactions/blob/main/docs/spike_emulator.md",
        "quote": "Any access key and secret are accepted.",
        "read_on": READ_ON,
    },
    {
        "what": "Real sequence numbers",
        "why": "The emulator's are short and only went up inside a shard. Real ones are assigned by Kinesis, and AWS says only that they generally grow over time.",
        "url": AWS_CONCEPTS,
        "quote": "Sequence numbers for the same partition key generally increase over time.",
        "read_on": READ_ON,
    },
    {
        "what": "A split stream, read by Spark or Flink",
        "why": "Not run. On this emulator both engines go wrong on a stream that was split or merged: Flink reads the closed shards again, and Spark 4's connector loses records. So the engines read a stream that was never split.",
        "url": "https://github.com/vijaysngrajput/Live_Transactions/blob/main/docs/spike_emulator.md",
        "quote": "Flink prints the same records again and again after a split or merge",
        "read_on": READ_ON,
    },
    {
        "what": "The bill",
        "why": "An emulator sends no bill. The prices are read from the AWS pricing page; nothing on this page was paid for.",
        "url": AWS_PRICING,
        "quote": "You’re charged for each shard at an hourly rate.",
        "read_on": READ_ON,
    },
]


# 4. Other carriers, in words only. Keys as the page-data block's "carriers" rows, plus the quote.
CARRIERS = [
    {
        "name": "Redpanda",
        "what": "A streaming platform that speaks Kafka's protocol, so Kafka's clients work with it. Its own page lists where it differs from Kafka.",
        "stream": "topic",
        "unit": "partition",
        "place": "offset",
        "url": "https://docs.redpanda.com/current/develop/kafka-clients/",
        "quote": "Apache Kafka® clients developed for Kafka protocol version 0.11 or later work with Redpanda",
        "also": [
            {"url": "https://docs.redpanda.com/current/get-started/architecture/", "quote": "Redpanda guarantees the order of events at the partition level."},
        ],
        "read_on": READ_ON,
    },
    {
        "name": "Apache Pulsar",
        "what": "An Apache project with its own protocol. Brokers serve the messages and Apache BookKeeper stores them. The reader's kind of subscription decides whether order is kept.",
        "stream": "topic; a partitioned topic is several topics inside",
        "unit": "partition",
        "place": "message ID, a position in a ledger",
        "url": "https://pulsar.apache.org/docs/next/concepts-messaging/",
        "quote": "Message ID indicates a message's specific position in a ledger and is unique within a Pulsar cluster.",
        "also": [
            {"url": "https://pulsar.apache.org/docs/next/concepts-messaging/", "quote": "Shared subscriptions do not guarantee message ordering or support cumulative acknowledgment."},
            {"url": "https://pulsar.apache.org/docs/next/concepts-architecture-overview/", "quote": "A BookKeeper cluster consisting of one or more bookies handles persistent storage of messages."},
        ],
        "read_on": READ_ON,
    },
    {
        "name": "Google Cloud Pub/Sub",
        "what": "A Google service. Its API shows no partitions or offsets: a message has an ID and a publish time given by the server, and the read position is what has been acknowledged. Order is off unless it is turned on.",
        "stream": "topic, read through a subscription",
        "unit": "ordering key",
        "place": "message ID; the reader's place is its acknowledgements",
        "url": "https://docs.cloud.google.com/pubsub/docs/subscription-overview",
        "quote": "By default, Pub/Sub offers at-least-once delivery with no ordering guarantees on all subscription types.",
        "also": [
            {"url": "https://docs.cloud.google.com/pubsub/docs/ordering", "quote": "To receive messages in order, you must enable message ordering in the subscription."},
            {"url": "https://docs.cloud.google.com/pubsub/docs/replay-overview", "quote": "A snapshot records the acknowledgment state of all the messages within a subscription at the moment of its creation."},
        ],
        "read_on": READ_ON,
    },
    {
        "name": "Azure Event Hubs",
        "what": "A Microsoft service with its own protocol, AMQP, and a Kafka endpoint on the Standard, Premium and Dedicated tiers. Every event has both an offset and a sequence number.",
        "stream": "event hub",
        "unit": "partition",
        "place": "offset and sequence number",
        "url": "https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-features",
        "quote": "An append-only log that stores events. Equivalent to a Kafka topic.",
        "also": [
            {"url": "https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview", "quote": "You can often use an event hub's Kafka endpoint from your applications without any code changes."},
        ],
        "read_on": READ_ON,
    },
    {
        "name": "Amazon MSK",
        "what": "AWS runs open-source Apache Kafka for you, beside Kinesis on the same cloud. It is Kafka, so the words are Kafka's. MSK Serverless also takes away choosing its size.",
        "stream": "topic",
        "unit": "partition",
        "place": "offset",
        "url": "https://docs.aws.amazon.com/msk/latest/developerguide/what-is-msk.html",
        "quote": "It runs open-source versions of Apache Kafka.",
        "also": [
            {"url": "https://docs.aws.amazon.com/msk/latest/developerguide/serverless.html", "quote": "MSK Serverless is fully compatible with Apache Kafka"},
        ],
        "read_on": READ_ON,
    },
]


# The new words. GLOSSARY.md's section "The comparison page: Kafka and Kinesis" holds the same
# meanings, word for word, and a test checks it.
WORDS_NEW = [
    {
        "word": "Shard",
        "meaning": "Kinesis's word for a partition: one of the logs a stream is split into. Order is kept inside a shard, and nowhere else.",
    },
    {
        "word": "Sequence number",
        "meaning": "Kinesis's word for an offset: the number a record is given when it is written. The numbers generally grow over time inside a shard, and they are not one after another.",
    },
    {
        "word": "Partition key",
        "meaning": "Kinesis's word for the key: the value sent with a record that picks its shard. Kinesis turns it into a number with MD5, and each shard owns a range of those numbers.",
    },
    {
        "word": "Shard limits and throttling",
        "meaning": "Each shard takes only so much a second, in records and in bytes. Past that, AWS refuses the extra, and the program must wait and try again. Kafka has no limit per partition, only quotas per client that the brokers can set.",
    },
    {
        "word": "Splitting and merging shards",
        "meaning": "Splitting turns one shard into two, each with half its keys. Merging turns two neighbouring shards into one. The old shard is closed, and is read to its end before the new ones.",
    },
    {
        "word": "Shared reads and enhanced fan-out",
        "meaning": "Shared reads: every reader of a shard asks for records, and they share one read limit. Enhanced fan-out: a registered reader gets its own read limit, and records are pushed to it.",
    },
    {
        "word": "Lease table",
        "meaning": "A DynamoDB table with one row per shard: which reader owns the shard, and the sequence number it has checkpointed. The Kinesis Client Library keeps it, as Kafka keeps committed offsets.",
    },
    {
        "word": "On-demand and provisioned",
        "meaning": "Two ways to run a Kinesis stream. Provisioned: you choose the shards and pay for each by the hour. On-demand: AWS sets the shards, and you pay for the data.",
    },
]
