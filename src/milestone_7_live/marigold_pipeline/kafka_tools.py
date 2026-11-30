"""Small helpers that talk to Kafka itself: make a topic, delete it, and measure lag."""

import time

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from marigold_pipeline.config import COPIES, KAFKA, PARTITIONS, Space


def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": KAFKA})


def is_up(timeout: float = 3.0) -> bool:
    """Is Kafka reachable? Used to say something helpful when Docker is not running."""
    try:
        return bool(admin().list_topics(timeout=timeout).brokers)
    except KafkaException:
        return False


def topic_exists(name: str) -> bool:
    return name in admin().list_topics(timeout=10).topics


def delete_topic(name: str) -> None:
    client = admin()
    if not topic_exists(name):
        return
    for done in client.delete_topics([name], operation_timeout=30).values():
        done.result(timeout=60)
    while topic_exists(name):  # a deleted topic takes a moment to be gone from every broker
        time.sleep(0.1)


def make_topic(
    name: str, partitions: int = PARTITIONS, copies: int = COPIES, settings: dict | None = None
) -> None:
    """Create a topic. The stream's messages carry the times of 27 November 2026, so by default
    the topic keeps messages for ever: Kafka decides what is old by the time of the message."""
    config = {"retention.ms": "-1", **(settings or {})}
    topic = NewTopic(name, num_partitions=partitions, replication_factor=copies, config=config)
    client = admin()  # kept in a name: a client that is thrown away never answers
    for done in client.create_topics([topic], operation_timeout=30).values():
        done.result(timeout=60)
    while True:  # wait until every partition has a leader
        found = admin().list_topics(timeout=10).topics.get(name)
        if (
            found
            and len(found.partitions) == partitions
            and all(p.leader >= 0 for p in found.partitions.values())
        ):
            return
        time.sleep(0.1)


def forget_group(group: str) -> None:
    """Delete a consumer group, and with it every offset it committed."""
    client = admin()
    try:
        for done in client.delete_consumer_groups([group], request_timeout=10).values():
            done.result(timeout=30)
    except KafkaException:
        pass  # the group was never there


def reset(space: Space, partitions: int = PARTITIONS, copies: int = COPIES) -> None:
    """Start a space from nothing: an empty topic, an empty dead-letter queue, no committed offsets, no schema."""
    from marigold_pipeline import registry

    registry.forget(space)
    delete_topic(space.topic)
    delete_topic(space.dlq)
    forget_group(space.group)
    make_topic(space.topic, partitions, copies)
    make_topic(space.dlq, 1, copies)


def dead_letters(space: Space) -> list[dict]:
    """Every message in the dead-letter queue, with the reason it was set aside."""
    reader = Consumer(
        {
            "bootstrap.servers": KAFKA,
            "group.id": f"look.{space.name}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        tp = TopicPartition(space.dlq, 0, 0)
        _, end = reader.get_watermark_offsets(tp, timeout=10, cached=False)
        reader.assign([tp])
        found = []
        while len(found) < end:
            record = reader.poll(5)
            if record is None:
                break
            if record.error():
                continue
            headers = {k: v.decode() for k, v in (record.headers() or [])}
            found.append(
                {
                    "value": record.value().decode(errors="replace"),
                    "raw": record.value(),
                    "key": (record.key() or b"").decode(),
                    **headers,
                }
            )
        return found
    finally:
        reader.close()


def lag(space: Space) -> list[dict]:
    """For every partition: where the log ends, what the group has committed, and the difference.

    Lag is the number of messages that are in the log and that the group has not committed yet.
    """
    looker = Consumer(
        {"bootstrap.servers": KAFKA, "group.id": space.group, "enable.auto.commit": False}
    )
    try:
        partitions = sorted(
            looker.list_topics(space.topic, timeout=10).topics[space.topic].partitions
        )
        committed = looker.committed(
            [TopicPartition(space.topic, p) for p in partitions], timeout=10
        )
        rows = []
        for tp in committed:
            _, end = looker.get_watermark_offsets(tp, timeout=10, cached=False)
            done = max(tp.offset, 0)
            rows.append(
                {"partition": tp.partition, "end": end, "committed": done, "lag": end - done}
            )
        return rows
    finally:
        looker.close()


def add_partitions(topic: str, total: int) -> None:
    """Give a topic more partitions while it runs. A key's new messages may go to a new partition."""
    from confluent_kafka.admin import NewPartitions

    client = (
        admin()
    )  # kept until the answer comes: a client let go too soon fails its requests with _DESTROY
    for future in client.create_partitions([NewPartitions(topic, total)]).values():
        future.result(timeout=30)


def murmur2(data: bytes) -> int:
    """Kafka's murmur2 hash of a key, as its Java client and librdkafka's murmur2_random compute it."""
    m, h = 0x5BD1E995, (0x9747B28C ^ len(data)) & 0xFFFFFFFF
    for i in range(len(data) // 4):
        k = int.from_bytes(data[i * 4 : i * 4 + 4], "little")
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> 24
        k = (k * m) & 0xFFFFFFFF
        h = ((h * m) & 0xFFFFFFFF) ^ k
    rest, tail = len(data) % 4, len(data) & ~3
    if rest == 3:
        h ^= data[tail + 2] << 16
    if rest >= 2:
        h ^= data[tail + 1] << 8
    if rest >= 1:
        h ^= data[tail]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h - (1 << 32) if h >= 1 << 31 else h


def partition_for(key: str, partitions: int) -> int:
    """The partition Kafka gives a message with this key: known before it is sent."""
    return (murmur2(key.encode()) & 0x7FFFFFFF) % partitions
