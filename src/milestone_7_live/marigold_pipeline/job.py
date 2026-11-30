"""The live Flink job. It runs inside the Flink cluster, not on your computer: PyFlink is installed in the image.

    flink run -d -py /opt/marigold_live/marigold_pipeline/job.py -pyfs /opt/marigold_live -- --space m7

    Kafka --> decode, the contract, the clock --> event time, a watermark per partition
          --> wallets (keyed by wallet): drop repeats, the balance, a hold for a payment before its
              top-up, and the spend alert --> Postgres and ClickHouse
          --> money per minute (keyed by minute and category) --> Postgres and ClickHouse
          side outputs: late payments, corrected clocks, spend alerts, and the dead-letter queue

What changes from milestone 6:

    milestone 6                                   milestone 7, live
    Postgres only                                 every total to Postgres and to ClickHouse, the serving store
    no spend alert                                a wallet over the limit inside the window: one alert
    the newest message counted: not written       each minute keeps when it was written, and the newest sent
                                                  time it holds, for the monitor's "how far behind"
                                                  --bug-double-refunds: the drill's bug, for the replay

Every write sets a row to its total. After a restore from a checkpoint, the events since that
checkpoint are read again and the same totals are written again: the end result is exactly once,
in Postgres. ClickHouse keeps, for each key, the row with the newest version: the same totals.
"""

import argparse
import io
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

sys.path.insert(0, "/opt/marigold_live")  # the milestone's own code, mounted into the cluster

from fastavro import parse_schema, schemaless_reader  # noqa: E402
from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import ByteArraySchema, SimpleStringSchema  # noqa: E402
from pyflink.common.time import Time  # noqa: E402
from pyflink.common.watermark_strategy import TimestampAssigner  # noqa: E402
from pyflink.datastream import CheckpointingMode, OutputTag, StreamExecutionEnvironment  # noqa: E402
from pyflink.datastream.connectors.base import DeliveryGuarantee  # noqa: E402
from pyflink.datastream.connectors.kafka import (  # noqa: E402
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction, ProcessFunction, RuntimeContext  # noqa: E402
from pyflink.datastream.state import (  # noqa: E402
    ListStateDescriptor,
    MapStateDescriptor,
    StateTtlConfig,
    ValueStateDescriptor,
)

from marigold_pipeline import schemas  # noqa: E402
from marigold_pipeline.config import (  # noqa: E402
    ALLOWED_LATENESS_HOURS,
    CHECKPOINT_SECONDS,
    CLOCK_TOLERANCE_SECONDS,
    HOLD_SECONDS,
    IDLE_MINUTES,
    IN_CLUSTER,
    PARALLELISM,
    SPEND_LIMIT_CENTS,
    SPEND_WINDOW_MINUTES,
    WATERMARK_MINUTES,
    Space,
)


# One event, after decoding: id, wallet, kind, cents, category, when it happened (ms), when it was sent (ms), clock corrected
def event_type():
    """The type of one event, made where it is used: a Flink type holds a link to Java, and cannot travel inside a function."""
    return Types.TUPLE(
        [
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.LONG(),
            Types.STRING(),
            Types.LONG(),
            Types.LONG(),
            Types.BOOLEAN(),
        ]
    )


ASIDE = OutputTag(
    "set-aside", Types.STRING()
)  # a message that can never be counted, with its reason
CLOCK = OutputTag(
    "clock-corrected", Types.STRING()
)  # an event whose clock was wrong, counted when it was sent
ALERT = OutputTag(
    "spend-alert", Types.STRING()
)  # a wallet that spent more than the limit inside the window
LATE = OutputTag(
    "late", Types.STRING()
)  # a payment older than the watermark when it arrived: kept, and recorded


def _ms(text: str) -> int:
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp() * 1000)


def _minute(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M")


class Decode(ProcessFunction):
    """Avro with the schema's id in front, the data contract, and the clock rule."""

    def __init__(self, registry: str, trust_clock: bool):
        self.registry, self.trust_clock = registry, trust_clock

    def open(self, runtime_context: RuntimeContext):
        self.known = {}  # schema id -> parsed schema: fetched once from the registry, then kept

    def _schema(self, schema_id: int):
        """The schema of an id: None if the registry has no such id. If the registry does not
        answer, wait and try again; after a few minutes, fail, and Flink restarts the task."""
        if schema_id not in self.known:
            for attempt in range(40):
                try:
                    with urllib.request.urlopen(
                        f"{self.registry}/schemas/ids/{schema_id}", timeout=10
                    ) as answer:
                        self.known[schema_id] = parse_schema(
                            json.loads(json.loads(answer.read())["schema"])
                        )
                    break
                except urllib.error.HTTPError as error:
                    if error.code == 404:  # the registry answered: it has no such schema
                        return None
                    time.sleep(min(5.0, 0.2 * 2**attempt))
                except Exception:  # noqa: BLE001 - the registry is down or slow: wait for it
                    time.sleep(min(5.0, 0.2 * 2**attempt))
            else:
                raise RuntimeError("The schema registry did not answer within a few minutes.")
        return self.known[schema_id]

    def process_element(self, value: bytes, ctx: ProcessFunction.Context):
        value = bytes(value)
        if len(value) < 6 or value[0] != 0:
            yield (
                ASIDE,
                json.dumps(
                    {"reason": "no known schema", "value": value[:80].decode(errors="replace")}
                ),
            )
            return
        schema_id = int.from_bytes(value[1:5], "big")
        schema = self._schema(schema_id)  # outside the try: a registry that is down is waited for
        if schema is None:
            yield ASIDE, json.dumps({"reason": f"no known schema: id {schema_id}"})
            return
        try:
            event = schemaless_reader(io.BytesIO(value[5:]), schema, None)
        except Exception as error:  # noqa: BLE001 - bytes that do not fit their schema are set aside, with the reason
            yield ASIDE, json.dumps({"reason": f"does not fit schema {schema_id}: {error}"})
            return
        broken = schemas.broken_rule(event)
        if broken:
            yield (
                ASIDE,
                json.dumps({"reason": broken, "transaction_id": event.get("transaction_id")}),
            )
            return
        happened, sent = _ms(event["event_time"]), _ms(event["sent_time"])
        corrected = False
        if not self.trust_clock and happened > sent + CLOCK_TOLERANCE_SECONDS * 1000:
            happened, corrected = (
                sent,
                True,
            )  # an event cannot happen after it was sent: count it when it was sent
            yield (
                CLOCK,
                json.dumps(
                    {
                        "transaction_id": event["transaction_id"],
                        "said": event["event_time"],
                        "counted_at": event["sent_time"],
                    }
                ),
            )
        cents = int(event["amount"].replace(".", ""))
        yield (
            event["transaction_id"],
            event["wallet_id"],
            event["kind"],
            cents,
            event["merchant_category"],
            happened,
            sent,
            corrected,
        )


class EventTime(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp: int) -> int:
        return value[5]


class Store:
    """One connection to Postgres per task. Every write sets a row to its total."""

    def __init__(self, dsn: str, schema: str):
        import psycopg

        self.dsn, self.schema = dsn, schema
        self.db = psycopg.connect(dsn, autocommit=True)

    def execute(self, sql: str, values: tuple) -> None:
        for attempt in range(60):  # the store may be down: wait, and try again
            try:
                self.db.execute(sql.format(schema=self.schema), values)
                return
            except Exception:  # noqa: BLE001
                time.sleep(min(5.0, 0.2 * 2**attempt))
                self._reconnect()
        raise RuntimeError("The store did not come back within a few minutes.")

    def _reconnect(self) -> None:
        import psycopg

        try:
            self.db.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            self.db = psycopg.connect(self.dsn, autocommit=True)
        except Exception:  # noqa: BLE001
            pass


# Each insert is written before ClickHouse answers, so a write that failed is retried. A plain insert:
# ClickHouse's own gathering of small inserts (async_insert) made each payment wait for its gathering
# timer, one at a time, and the job counted a backlog far slower. Each plain insert makes a small part,
# and ClickHouse merges them in the background. The rate is the scorecard's backlog row.
INSERT = "async_insert=0"


class Serving:
    """The serving store, ClickHouse, over its HTTP interface. A row is set by inserting it with a newer version.

    The tables are ReplacingMergeTree: ClickHouse keeps, for each key, the row with the highest
    version. A query that must see one row per key reads with FINAL. One small insert per changed
    row, answered once it is written; ClickHouse merges the small parts in the background.
    """

    def __init__(self, url: str, database: str):
        self.url, self.database = url, database

    def insert(self, table: str, row: dict) -> None:
        query = f"INSERT INTO {self.database}.{table} FORMAT JSONEachRow"
        address = self.url + "/?" + INSERT + "&query=" + urllib.parse.quote(query)
        for attempt in range(30):  # the serving store may be down: wait, and try again
            try:
                request = urllib.request.Request(
                    address, data=json.dumps(row).encode(), method="POST"
                )
                with urllib.request.urlopen(request, timeout=10):
                    return
            except Exception:  # noqa: BLE001
                time.sleep(min(5.0, 0.2 * 2**attempt))
        raise RuntimeError("The serving store did not come back within a minute.")


def _ttl(hours: float) -> StateTtlConfig:
    """How long a key's state is kept. Time, not Duration: a Python function in a task cannot call Java."""
    return StateTtlConfig.new_builder(Time.milliseconds(int(hours * 3600 * 1000))).build()


SET_MINUTE = """
INSERT INTO "{schema}".money_per_minute AS m (minute, merchant_category, payments, amount_cents, updated_at_ms, newest_sent_ms) VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (minute, merchant_category) DO UPDATE SET payments = excluded.payments, amount_cents = excluded.amount_cents, updated_at_ms = excluded.updated_at_ms,
  newest_sent_ms = GREATEST(m.newest_sent_ms, excluded.newest_sent_ms)
"""
SET_WALLET = """
INSERT INTO "{schema}".wallet_balance (wallet_id, balance_cents, transactions, lowest_cents) VALUES (%s, %s, %s, %s)
ON CONFLICT (wallet_id) DO UPDATE SET balance_cents = excluded.balance_cents, transactions = excluded.transactions, lowest_cents = excluded.lowest_cents
"""
CLOSE_MINUTE = 'UPDATE "{schema}".money_per_minute SET closed_at_ms = coalesce(closed_at_ms, %s) WHERE minute = %s AND merchant_category = %s'
TRACE = 'INSERT INTO "{schema}".counted_at (transaction_id, at_ms) VALUES (%s, %s) ON CONFLICT DO NOTHING'


class MoneyPerMinute(KeyedProcessFunction):
    """Keyed by minute and category. Each payment updates its minute at once, late or not.

    Allowed lateness, in event time: a minute's totals are kept until the watermark passes the end
    of the minute plus ALLOWED_LATENESS_HOURS. Then a timer lets them go. A payment for a minute
    let go is too late: it is recorded on the side output of late events, as not counted, and the
    stored total is left as it is. Every write sets the row to a total kept in checkpointed state,
    so a restore writes the same totals again: never a total read back from the store.
    """

    def __init__(self, dsn: str, schema: str, trace: bool, serving: str):
        self.dsn, self.schema, self.trace, self.serving = dsn, schema, trace, serving

    def open(self, runtime_context: RuntimeContext):
        self.totals = runtime_context.get_state(
            ValueStateDescriptor("totals", Types.TUPLE([Types.INT(), Types.LONG()]))
        )
        # One flag per minute and category, kept when the totals are let go: it tells a minute
        # that was let go from a new one. Without it, a payment too late would start its minute at
        # zero and overwrite the stored total.
        self.seen = runtime_context.get_state(ValueStateDescriptor("seen", Types.BOOLEAN()))
        self.store = Store(self.dsn, self.schema)
        self.serve = Serving(self.serving, self.schema)

    def process_element(self, value, ctx: KeyedProcessFunction.Context):
        minute, category = ctx.get_current_key()
        watermark = ctx.timer_service().current_watermark()
        stored = self.totals.value()
        if stored is None and self.seen.value():  # its minute was let go: too late to count
            yield LATE, _late(value, minute, watermark, counted=False)
            return
        payments, cents = stored or (0, 0)
        payments, cents = payments + 1, cents + value[3]
        self.totals.update((payments, cents))
        self.seen.update(True)
        now = int(time.time() * 1000)
        self.store.execute(SET_MINUTE, (minute, category, payments, cents, now, value[6]))
        self.serve.insert(
            "money_per_minute",
            {"minute": minute, "merchant_category": category, "payments": payments, "amount_cents": cents, "version": now},
        )  # fmt: skip
        if self.trace:
            self.store.execute(TRACE, (value[0], int(time.time() * 1000)))
        end = _ms(minute + ":00") + 60_000
        if (
            value[5] < watermark
        ):  # older than the watermark: late. Counted all the same, and recorded
            yield LATE, _late(value, minute, watermark, counted=True)
        else:  # when the watermark passes the end of this minute, the minute is closed
            ctx.timer_service().register_event_time_timer(end)
        ctx.timer_service().register_event_time_timer(
            end + LATENESS_MS
        )  # then its totals are let go

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        minute, category = ctx.get_current_key()
        if timestamp == _ms(minute + ":00") + 60_000:
            self.store.execute(CLOSE_MINUTE, (int(time.time() * 1000), minute, category))
        else:  # the allowed lateness has passed: the totals go; the flag stays
            self.totals.clear()
        yield from ()  # PyFlink reads what a timer gives back: here, nothing


def _late(value, minute: str, watermark: int, counted: bool) -> str:
    return json.dumps({"transaction_id": value[0], "minute": minute, "happened_ms": value[5], "watermark_ms": watermark, "counted": counted})  # fmt: skip


LATENESS_MS = int(ALLOWED_LATENESS_HOURS * 3600 * 1000)


class Wallets(KeyedProcessFunction):
    """Keyed by wallet, from the start: one key keeps a wallet's events in the order they were sent.

    It drops a repeated id (the ids a wallet has seen are in its state, for two hours), keeps the
    balance, and holds a payment that would take the wallet below zero, up to HOLD_SECONDS, waiting
    for a top-up. Every event it counts goes on, in order, to money per minute.

    Why not drop repeats keyed by transaction id first? A second key_by mixes the order of a wallet's
    events on their way back together: a payment can overtake the top-up that came before it.
    """

    def __init__(
        self,
        dsn: str,
        schema: str,
        hold: bool,
        serving: str,
        bug: bool = False,
        hold_seconds: float = HOLD_SECONDS,
    ):
        self.dsn, self.schema, self.hold, self.serving, self.bug, self.hold_seconds = (
            dsn,
            schema,
            hold,
            serving,
            bug,
            hold_seconds,
        )

    def open(self, runtime_context: RuntimeContext):
        seen = MapStateDescriptor("seen", Types.STRING(), Types.BOOLEAN())
        seen.enable_time_to_live(_ttl(ALLOWED_LATENESS_HOURS))
        self.seen = runtime_context.get_map_state(seen)
        balance = ValueStateDescriptor(
            "balance", Types.TUPLE([Types.LONG(), Types.INT(), Types.LONG()])
        )
        self.balance = runtime_context.get_state(balance)
        self.held = runtime_context.get_list_state(ListStateDescriptor("held", event_type()))
        recent = ListStateDescriptor(
            "recent", Types.TUPLE([Types.STRING(), Types.LONG(), Types.LONG()])
        )
        self.recent = runtime_context.get_list_state(
            recent
        )  # the wallet's payments of the last five minutes
        self.alerted = runtime_context.get_state(ValueStateDescriptor("alerted", Types.BOOLEAN()))
        self.store = Store(self.dsn, self.schema)
        self.serve = Serving(self.serving, self.schema)

    def _spend(self, wallet: str, e):
        """The spend alert: more than the limit, inside the window of event time. Raised once per overspend."""
        start, kept = e[5] - SPEND_WINDOW_MINUTES * 60_000, list(self.recent.get() or [])
        newest = max([r[1] for r in kept] + [e[5]])
        # kept for the window and the allowed lateness: a payment that arrives late still finds the ones before it
        forget = newest - SPEND_WINDOW_MINUTES * 60_000 - LATENESS_MS
        recent = [r for r in kept if r[1] > forget] + [(e[0], e[5], e[3])]
        self.recent.update(recent)
        # the window ends at this payment: a payment that happened after it, counted earlier, is not in it
        window = [r for r in recent if start < r[1] <= e[5]]
        spent = sum(r[2] for r in window)
        if spent > SPEND_LIMIT_CENTS and not self.alerted.value():
            self.alerted.update(True)
            yield ALERT, json.dumps({"transaction_id": f"{wallet}@{e[5]}", "wallet_id": wallet, "at_ms": e[5], "spent_cents": spent,
                                     "since_ms": min(r[1] for r in window), "transactions": sorted(r[0] for r in window), "raised_at_ms": int(time.time() * 1000)})  # fmt: skip
        elif spent <= SPEND_LIMIT_CENTS:
            self.alerted.update(False)

    def _apply(self, wallet: str, events: list):
        balance, count, lowest = self.balance.value() or (0, 0, 0)
        events = sorted(events, key=lambda e: e[5])  # in the order they happened
        for e in events:
            if (
                e[2] == "refund" and self.bug
            ):  # the bug of the drill: every refund is given back twice
                balance += 2 * e[3]
            else:
                balance += -e[3] if e[2] == "payment" else e[3]
            count += 1
            lowest = min(lowest, balance)
            if e[2] == "payment":
                yield from self._spend(wallet, e)
        self.balance.update((balance, count, lowest))
        self.store.execute(SET_WALLET, (wallet, balance, count, lowest))
        self.serve.insert(
            "wallet_balance",
            {
                "wallet_id": wallet,
                "balance_cents": balance,
                "transactions": count,
                "version": int(time.time() * 1000),
            },
        )
        yield from events

    def process_element(self, value, ctx: KeyedProcessFunction.Context):
        if self.seen.contains(value[0]):  # the same id again: the app sent it twice
            return
        self.seen.put(value[0], True)
        wallet = ctx.get_current_key()
        balance = (self.balance.value() or (0, 0, 0))[0]
        waiting = list(self.held.get() or [])
        owed = sum(e[3] for e in waiting if e[2] == "payment")
        if self.hold and value[2] == "payment" and balance - owed - value[3] < 0:
            self.held.add(value)  # it would go below zero: wait for a top-up of this wallet
            ctx.timer_service().register_processing_time_timer(
                int(time.time() * 1000) + int(self.hold_seconds * 1000)
            )
        elif (
            waiting and value[2] != "payment"
        ):  # the top-up came: count it, and the payments that waited
            self.held.clear()
            yield from self._apply(wallet, waiting + [value])
        else:
            yield from self._apply(wallet, [value])

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        waiting = list(self.held.get() or [])
        if (
            waiting
        ):  # no top-up came: the payments are counted, and the wallet is below zero for real
            self.held.clear()
            yield from self._apply(ctx.get_current_key(), waiting)


class Record(ProcessFunction):
    """Write a side output to its own table."""

    def __init__(self, dsn: str, schema: str, table: str):
        self.dsn, self.schema, self.table = dsn, schema, table

    def open(self, runtime_context: RuntimeContext):
        self.store = Store(self.dsn, self.schema)

    def process_element(self, value: str, ctx: ProcessFunction.Context):
        row = json.loads(value)
        self.store.execute(
            f'INSERT INTO "{{schema}}".{self.table} (transaction_id, what) VALUES (%s, %s) ON CONFLICT (transaction_id) DO UPDATE SET what = excluded.what',
            (row["transaction_id"], value),
        )
        yield value


def build(
    space: Space,
    trust_clock: bool,
    hold: bool,
    idle_seconds: float,
    trace: bool,
    parallelism: int = PARALLELISM,
    bug: bool = False,
    hold_seconds: float = HOLD_SECONDS,
) -> StreamExecutionEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(parallelism)  # three: one task per partition
    env.enable_checkpointing(CHECKPOINT_SECONDS * 1000, CheckpointingMode.EXACTLY_ONCE)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(IN_CLUSTER["kafka"])
        .set_topics(space.topic)
        .set_group_id(space.group)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(ByteArraySchema())
        .set_property(
            "partition.discovery.interval.ms", "1000"
        )  # a partition added while it runs is found within a second
        .build()
    )
    raw = env.from_source(
        source, WatermarkStrategy.no_watermarks(), "Kafka: " + space.topic
    ).uid(
        "kafka-source"
    )  # a uid on each operator that keeps state: a savepoint finds it again in a new version of the code
    decoded = (
        raw.process(Decode(IN_CLUSTER["registry"], trust_clock), event_type())
        .name("Decode, the contract, the clock")
        .uid("decode")
    )

    strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_minutes(WATERMARK_MINUTES)
    )
    if (
        idle_seconds > 0
    ):  # before the timestamp assigner: in PyFlink, with_idleness returns a new strategy without it
        strategy = strategy.with_idleness(Duration.of_millis(int(idle_seconds * 1000)))
    strategy = strategy.with_timestamp_assigner(EventTime())
    timed = decoded.assign_timestamps_and_watermarks(strategy).uid(
        "watermarks"
    )  # a watermark per task: per partition while each task reads one partition

    store = IN_CLUSTER["store"]
    counted = (
        timed.key_by(lambda e: e[1], Types.STRING())
        .process(
            Wallets(store, space.schema, hold, IN_CLUSTER["clickhouse"], bug, hold_seconds),
            event_type(),
        )
        .name("Wallets: repeats, balance, the hold")
        .uid("wallets")
    )
    money = (
        counted.filter(lambda e: e[2] == "payment")
        .key_by(lambda e: (_minute(e[5]), e[4]), Types.TUPLE([Types.STRING(), Types.STRING()]))
        .process(
            MoneyPerMinute(store, space.schema, trace, IN_CLUSTER["clickhouse"]), Types.STRING()
        )
        .name("Money per minute")
        .uid("money-per-minute")
    )

    money.get_side_output(LATE).process(
        Record(store, space.schema, "late_events"), Types.STRING()
    ).name("Late events")
    decoded.get_side_output(CLOCK).process(
        Record(store, space.schema, "corrected_clocks"), Types.STRING()
    ).name("Corrected clocks")
    counted.get_side_output(ALERT).process(
        Record(store, space.schema, "spend_alerts"), Types.STRING()
    ).name("Spend alerts")
    dlq = (
        KafkaSink.builder()
        .set_bootstrap_servers(IN_CLUSTER["kafka"])
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(space.dlq)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )
    decoded.get_side_output(ASIDE).sink_to(dlq).name("Dead-letter queue")
    return env


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--space", default="m7")
    parser.add_argument(
        "--trust-clock", action="store_true", help="no clock rule: believe every phone's clock"
    )
    parser.add_argument(
        "--no-hold", action="store_true", help="count a payment at once, even before its top-up"
    )
    parser.add_argument(
        "--idle-seconds",
        type=float,
        default=IDLE_MINUTES * 60.0,
        help="a partition with nothing for this long no longer holds the watermark back",
    )
    parser.add_argument(
        "--trace", action="store_true", help="write when each payment was counted, for freshness"
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=PARALLELISM,
        help="copies of each operator; one per partition",
    )
    parser.add_argument(
        "--bug-double-refunds",
        action="store_true",
        help="the bug of the drill: every refund is given back twice",
    )
    parser.add_argument(
        "--hold-seconds",
        type=float,
        default=HOLD_SECONDS,
        help="how long a payment before its top-up waits",
    )
    args = parser.parse_args(argv)
    space = Space(args.space)
    env = build(
        space,
        args.trust_clock,
        not args.no_hold,
        args.idle_seconds,
        args.trace,
        args.parallelism,
        args.bug_double_refunds,
        hold_seconds=args.hold_seconds,
    )
    env.execute(f"marigold {space.name}")


if __name__ == "__main__":
    main()
