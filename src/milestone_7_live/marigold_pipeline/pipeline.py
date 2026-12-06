"""Play the fixed stream through the Flink job, and hold the dashboard against the answer key.

Flink handles one event at a time, as it arrives, on the computer's clock. So `play` sends the
stream at SPEED times real speed: ninety minutes in about three. The job's rules
that count in seconds (a quiet partition, a payment waiting for its top-up) are scaled by the
same speed, so the stream sees the same rules it would see at real speed.

    drill "stop-with-a-savepoint"   at 12:20 the job is stopped with a savepoint, and a new job is
                                    started from it, as for a new version of the code
    drill "kill-the-taskmanager"    at 12:20 the TaskManager's container is killed and started again;
                                    Flink restarts the job from its last checkpoint
    drill "a-quiet-partition"       partition 0 gets nothing from 12:40 to 12:50, then all of it at once
    drill "a-payment-before-its-top-up"
                                    W090's top-up and payment are sent the other way round
    drill "a-broken-message"        one message is cut off in the middle: it has no schema at all
"""

import json
import time
from dataclasses import dataclass, field
from datetime import datetime

from compare import tables
from compare.compare import compare
from generator import planted
from generator import play as stream
from generator.play import Sent
from marigold_pipeline import batch_total, flink, kafka_tools, monitor, objectstore, serving
from marigold_pipeline.config import (
    CLEARS_WITHIN_SECONDS,
    HOLD_SECONDS,
    HOT_MERCHANT,
    IDLE_MINUTES,
    MORE_PARTITIONS,
    MORE_PARTITIONS_AT,
    PARTITIONS,
    SALE_FROM,
    SALE_TIMES,
    SALE_UNTIL,
    STOPPED_SECONDS,
    STORE,
    Space,
    space,
)
from marigold_pipeline.sender import Sender
from marigold_pipeline.store import (
    below_zero,
    closed_minutes,
    counted,
    make_tables,
    payments_counted,
    recorded,
)

SPEED = 30
DRILLS = {
    "none": "A quiet day: nothing is stopped",
    "stop-with-a-savepoint": "At 12:20 the job is stopped with a savepoint, and started again from it",
    "kill-the-taskmanager": "At 12:20 the TaskManager is killed; Flink restarts the job from its last checkpoint",
    "a-quiet-partition": "Partition 0 gets nothing from 12:40 to 12:50, then all of it at once",
    "a-payment-before-its-top-up": "W090's payment is sent before the top-up that pays for it",
    "a-broken-message": "One message, sent at 12:27:07, is cut off in the middle",
    "sale-day": "From 12:50 to 12:52, ten times the traffic, the extra all at one merchant",
    "add-partitions": "At 12:40 the topic goes from three partitions to six, while the stream runs",
    "a-bug-that-doubles-refunds": "A release counts every refund twice; then the log is replayed through the fixed job",
    "the-job-falls-behind": "At 12:20 the job is stopped for twenty seconds while the phones keep sending, then started from its savepoint: the alert fires, then clears",
}
SAME_AS = {
    "stop-the-reader": "stop-with-a-savepoint",
    "stop-the-job": "stop-with-a-savepoint",
    "crash-the-reader": "kill-the-taskmanager",
}


def drill_name(drill) -> str:
    name = getattr(drill, "name", drill) or "none"
    return SAME_AS.get(name, name)


@dataclass
class Run:
    drill: str
    trust_clock: bool
    hold: bool
    sent: int = 0
    seconds: float = 0.0
    savepoint: str = ""
    restarts: int = 0
    checkpoints: dict = field(default_factory=dict)
    held: list = field(default_factory=list)  # the quiet partition's messages, sent at 12:50
    closed_while_quiet: int | None = None  # minutes closed while partition 0 was quiet
    late: list = field(default_factory=list)
    corrected: list = field(default_factory=list)
    set_aside: int = 0
    below_zero: dict = field(default_factory=dict)
    partition_of: dict = field(default_factory=dict)
    result: dict = field(default_factory=dict)
    served: dict = field(default_factory=dict)  # the same compare, on the serving store
    alerts: list = field(default_factory=list)
    sale_alerts: list = field(default_factory=list)  # alerts of the sale day's made-up L wallets
    samples: list = field(
        default_factory=list
    )  # (seconds into the run, lag, seconds since the newest write, seconds of the stream behind)
    sale: dict = field(default_factory=dict)  # sale day: the extra payments, per (minute, category)
    busiest: dict = field(default_factory=dict)  # records handled by each copy of money per minute
    hot_work: list = field(
        default_factory=list
    )  # sale day: each hot key's payments, of its minute's
    monitor_stopped_at: float = 0.0  # time.monotonic() when the monitor stopped writing samples
    moved: list = field(
        default_factory=list
    )  # add partitions: wallets whose messages went to two partitions
    repair: dict = field(default_factory=dict)


def _swapped(messages: list) -> list:
    """W090's top-up at 12:12:03 and its payment 1.2 seconds later, sent the other way round.

    The pair is the first top-up of W090 at or after ONE_READER_DOWN_FROM, the moment milestone 2
    planted it, and the payment that follows it.
    """
    wallet = [i for i, m in enumerate(messages) if m.wallet_id == planted.QUICK_PAIR]
    first = next(
        i
        for i in wallet
        if messages[i].kind == "top_up" and messages[i].sent_time >= planted.ONE_READER_DOWN_FROM
    )
    second = wallet[wallet.index(first) + 1]
    messages = list(messages)
    messages[first], messages[second] = messages[second], messages[first]
    return messages


def _settle(where: Space, expected: int, payments: int, seconds: float = 900) -> None:
    """Wait until the wallets hold `expected` transactions and money per minute `payments` payments, or
    nothing has changed for a while. Both: on a sale day the minutes' hot key finishes long after the wallets."""
    deadline, last, still = time.monotonic() + seconds, None, time.monotonic()
    while time.monotonic() < deadline:
        now = (counted(STORE, where.schema), payments_counted(STORE, where.schema))
        if now[0] >= expected and now[1] >= payments:
            return
        if now != last:
            last, still = now, time.monotonic()
        elif time.monotonic() - still > 30:
            return
        time.sleep(0.3)


def play(
    where: Space | str | None = None,
    drill="none",
    trust_clock: bool = False,
    hold: bool = True,
    speed: float = SPEED,
    idle: bool = True,
    say=lambda *a: None,
    sent=lambda message: None,
) -> Run:
    """One run of the whole stream through the Flink job. `sent` is told of every message, as it goes."""
    where = where if isinstance(where, Space) else space(where)
    drill = drill_name(drill)
    if drill not in DRILLS:
        raise ValueError(f"No drill {drill!r} in milestone 7. There are: {', '.join(DRILLS)}")
    flink.cancel_all(f"marigold {where.name}")
    kafka_tools.reset(where)
    objectstore.forget(where)
    make_tables(STORE, where.schema, empty=True)
    serving.make_tables(where, empty=True)
    run = Run(drill, trust_clock, hold)
    options = [] + (["--trust-clock"] if trust_clock else []) + ([] if hold else ["--no-hold"])
    options += ["--idle-seconds", f"{IDLE_MINUTES * 60 / speed if idle else 0:.3f}"]
    options += [
        "--hold-seconds",
        f"{HOLD_SECONDS / speed:.3f}",
    ]  # the hold, in the stream's own time, as the idle rule
    if drill == "a-bug-that-doubles-refunds":
        options.append("--bug-double-refunds")
    job = flink.start(where, *options)
    say(f"job {job} running")

    extras = ("resend", "broken") if drill == "a-broken-message" else ("resend",)
    messages = stream.stream(extras)
    if drill == "a-payment-before-its-top-up":
        messages = _swapped(messages)
    sender = Sender(
        where,
        version=2,
        settings={"topic.metadata.refresh.interval.ms": 1000}
        if drill == "add-partitions"
        else None,
    )
    watching = monitor.Watch(where, run.samples).start()
    sale_from, sale_until = datetime.fromisoformat(SALE_FROM), datetime.fromisoformat(SALE_UNTIL)
    grown = False
    began, first = time.monotonic(), messages[0].sent_time
    stopped_at = planted.READER_DOWN_FROM
    restart_at = None
    for message in messages:
        due = (message.sent_time - first).total_seconds() / speed
        time.sleep(max(0.0, due - (time.monotonic() - began)))
        if (
            drill in ("stop-with-a-savepoint", "kill-the-taskmanager")
            and stopped_at
            and message.sent_time >= stopped_at
        ):
            stopped_at = None
            sender.flush()
            if drill == "stop-with-a-savepoint":
                run.savepoint = flink.stop_with_savepoint(job, where)
                say(f"12:20 stopped with a savepoint: {run.savepoint}")
                job = flink.start(where, *options, savepoint=run.savepoint)
            else:
                _kill_the_taskmanager(job)
                say("12:20 the TaskManager was killed, and started again")
            began = (
                time.monotonic() - due
            )  # the stream paused while the job stopped: carry on from this message
        if drill == "the-job-falls-behind":
            if stopped_at and message.sent_time >= stopped_at:
                stopped_at = None
                run.savepoint = flink.stop_with_savepoint(job, where)
                restart_at = time.monotonic() + STOPPED_SECONDS
                say(f"12:20 the job is stopped for {STOPPED_SECONDS} s; the phones keep sending")
            elif restart_at and time.monotonic() >= restart_at:
                restart_at = None
                job = flink.start(where, *options, savepoint=run.savepoint)
                say("the job is started again from its savepoint")
                began = (
                    time.monotonic() - due
                )  # the sender waited while the job started: carry on from here
        if drill == "a-quiet-partition":
            if planted.QUIET_FROM <= message.sent_time < planted.QUIET_UNTIL:
                # the partition the wallet's key hashes to: known before the message is sent,
                # so a wallet that first sends inside the quiet ten minutes is held back too
                if (
                    kafka_tools.partition_for(message.wallet_id, PARTITIONS)
                    == planted.QUIET_PARTITION
                ):
                    run.held.append(message)
                    continue
            elif (
                run.held
                and message.sent_time >= planted.QUIET_UNTIL
                and run.closed_while_quiet is None
            ):
                time.sleep(2)
                quiet_minutes = {
                    m
                    for m in closed_minutes(STORE, where.schema)
                    if planted.QUIET_FROM.strftime("%Y-%m-%dT%H:%M") <= m
                }
                run.closed_while_quiet = len(quiet_minutes)
                for held in run.held:  # partition 0 wakes up: ten minutes of its messages at once
                    sender.send(held)
                    sent(held)
                    run.sent += 1
        if (
            drill == "add-partitions"
            and not grown
            and message.sent_time >= datetime.fromisoformat(MORE_PARTITIONS_AT)
        ):
            grown = True
            sender.flush()
            kafka_tools.add_partitions(where.topic, MORE_PARTITIONS)
            say(f"12:40 the topic has {MORE_PARTITIONS} partitions")
        if drill == "sale-day" and sale_from <= message.sent_time < sale_until:
            for extra in _sale(message, len(run.sale.get("ids", []))):
                sender.send(extra)
                sent(extra)
                run.sale.setdefault("ids", []).append(extra.transaction_id)
                run.sale.setdefault("minutes", {})[extra.transaction_id] = (
                    message.sent_time.strftime("%Y-%m-%dT%H:%M")
                )
        sender.send(message)
        sent(message)
        run.sent += 1
    sender.flush()
    run.seconds = round(time.monotonic() - began, 1)
    time.sleep(
        HOLD_SECONDS / speed + 1
    )  # a payment still waiting for a top-up is counted when its timer fires
    sale = len(run.sale.get("ids", []))
    whole = [m for m in messages if not m.extra]  # not the resent copy, nor the cut-off message
    paid = sum(1 for m in whole if m.kind == "payment")
    _settle(where, len(whole) + sale, paid + sale)
    if drill in ("the-job-falls-behind", "sale-day"):
        time.sleep(
            CLEARS_WITHIN_SECONDS
        )  # caught up: the monitor writes on, and an alert can clear
    run.checkpoints = flink.checkpoints(job)
    run.restarts = flink.restarts(job)
    # a restart counts afresh: a new job after a savepoint, or any restart Flink made itself
    restarted = run.restarts > 0 or drill in ("stop-with-a-savepoint", "the-job-falls-behind")
    run.busiest = flink.records_per_copy(
        job, "Money per minute", None if restarted else payments_counted(STORE, where.schema)
    )
    run.monitor_stopped_at = time.monotonic()  # the alert watcher counts a clear only before this
    watching.stop()
    flink.cancel(job)
    run.partition_of = dict(sender.partition_of)
    run.late = recorded(STORE, where.schema, "late_events")
    run.corrected = recorded(STORE, where.schema, "corrected_clocks")
    run.set_aside = len(kafka_tools.dead_letters(where))
    run.below_zero = {
        w: c for w, c in below_zero(STORE, where.schema).items() if not w.startswith("L")
    }
    raised = recorded(STORE, where.schema, "spend_alerts")
    run.alerts = [
        a for a in raised if not a["wallet_id"].startswith("L")
    ]  # the stream's own wallets
    run.sale_alerts = [
        a for a in raised if a["wallet_id"].startswith("L")
    ]  # the sale's made-up wallets
    made, served = tables.read_postgres(STORE, where.schema), serving.read(where)
    if run.sale:
        minutes = made["money_per_minute"]
        run.hot_work = [
            {
                "minute": minute[-5:],
                "key": minutes[(minute, HOT_MERCHANT[1])]["payments"],
                "minute_payments": sum(
                    v["payments"] for (m, _), v in minutes.items() if m == minute
                ),
            }
            for minute in sorted(set(run.sale["minutes"].values()))
        ]  # a key lives on one copy: its share of its minute is that copy's share of the minute's work
        made, served = _without_sale(made, run.sale), _without_sale(served, run.sale)
    run.result, run.served = compare(made), compare(served)
    if drill == "add-partitions":
        partitions: dict[str, set] = {}
        for m in messages:
            if m.transaction_id in run.partition_of:
                partitions.setdefault(m.wallet_id, set()).add(run.partition_of[m.transaction_id])
        run.moved = sorted(w for w, p in partitions.items() if len(p) > 1)
    if drill == "a-bug-that-doubles-refunds":
        # the nightly batch total adds the log up with its own code, which never had the bug
        before = len(batch_total.run(where)["wallets_differ_from_stream"])
        run.repair = replay(where, options=[o for o in options if o != "--bug-double-refunds"])
        run.repair["batch_differs"] = (
            before,
            len(batch_total.run(where)["wallets_differ_from_stream"]),
        )
    return run


def shown(message) -> str:
    """One message as it is sent, on one line: when, which, what, and anything the answer key planted in it."""
    try:
        event = json.loads(message.text)
    except ValueError:
        return f"  {message.sent_time:%H:%M:%S}  {message.transaction_id:<11}  cut off in the middle: no schema at all"
    cents = round(float(event["amount"]) * 100)
    where = f"{event['merchant_id']} {event['merchant_category']}" if event["merchant_id"] else ""
    amount = f"${cents / 100:.2f}"
    line = f"  {message.sent_time:%H:%M:%S}  {message.transaction_id:<11}  {event['kind']:<8} {amount:>8}  {where:<16}"
    happened = datetime.fromisoformat(event["event_time"])
    late = (message.sent_time - happened).total_seconds()
    if message.extra == "resend":
        line += "  sent again: the same transaction twice"
    elif late > 60:
        line += f"  happened {happened:%H:%M:%S}: {late / 60:.0f} min late"
    elif late < -60:
        line += f"  its clock says {happened:%H:%M:%S}: {-late / 60:.0f} min ahead"
    return line.rstrip()


SALE_WALLETS = 40


def _sale(message, n: int) -> list:
    """Nine more payments for each real message of the sale's two minutes, all at the hot merchant."""
    merchant, category = HOT_MERCHANT
    out = []
    for k in range(SALE_TIMES - 1):
        i = n + k
        transaction = f"SALE-{i:05d}"
        wallet = f"L{i % SALE_WALLETS + 1:03d}"
        cents = 1000 + (i * 37) % 2000
        when = message.sent_time.isoformat(timespec="milliseconds")
        text = json.dumps({"transaction_id": transaction, "wallet_id": wallet, "kind": "payment", "amount": f"{cents // 100}.{cents % 100:02d}",
                           "merchant_id": merchant, "merchant_category": category, "event_time": when, "sent_time": when})  # fmt: skip
        out.append(Sent(message.sent_time, wallet, transaction, text, "payment"))
    return out


def _without_sale(made: dict, sale: dict) -> dict:
    """The store less the sale day's extra payments, to hold it against the answer key, which has none."""
    minutes = {k: dict(v) for k, v in made["money_per_minute"].items()}
    for transaction in sale.get("ids", []):
        i = int(transaction.split("-")[1])
        cents = 1000 + (i * 37) % 2000
        key = (sale["minutes"][transaction], HOT_MERCHANT[1])
        minutes[key]["payments"] -= 1
        minutes[key]["amount_cents"] -= cents
    minutes = {k: v for k, v in minutes.items() if v["payments"] or v["amount_cents"]}
    wallets = {w: v for w, v in made["wallet_balance"].items() if not w.startswith("L")}
    return {"money_per_minute": minutes, "wallet_balance": wallets}


def replay(where: Space, options: list) -> dict:
    """The repair: the fixed job, with no checkpoint, reads the whole log again from the start, and
    builds every total again in both stores. The stores are emptied first, so the wait below is for the
    replay itself: the buggy run had already counted every transaction (the bug changes balances, not counts)."""
    flink.cancel_all(f"marigold {where.name}")
    objectstore.forget(where)
    make_tables(STORE, where.schema, empty=True)
    serving.make_tables(where, empty=True)
    empty = (counted(STORE, where.schema), payments_counted(STORE, where.schema))
    whole = stream.stream(())
    began = time.monotonic()  # from the start of the fixed job to its last total, start-up included
    job = flink.start(where, *options)
    _settle(where, len(whole), sum(1 for m in whole if m.kind == "payment"), seconds=300)
    seconds = round(time.monotonic() - began, 1)
    flink.cancel(job)
    return {
        "seconds": seconds,
        "empty_before": empty,  # both counts 0: the wait was for the replay, not the old run's rows
        "result": compare(tables.read_postgres(STORE, where.schema)),
        "served": compare(serving.read(where)),
    }


def _kill_the_taskmanager(job: str) -> None:
    import subprocess

    subprocess.run(["docker", "kill", "marigold-flink-tm"], capture_output=True, timeout=60)
    subprocess.run(["docker", "start", "marigold-flink-tm"], capture_output=True, timeout=60)
    time.sleep(3)
    flink.wait_running(job, seconds=240)
