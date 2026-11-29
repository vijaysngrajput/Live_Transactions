"""Milestone 4 from a terminal. Run these from the milestone's folder.

First, from the project folder:  docker compose --profile m4 up -d

On the stream's own clock: the whole stream in a few seconds, the same numbers every time.

    uv run python -m marigold_pipeline play
    uv run python -m marigold_pipeline play --drill crash-the-reader
    uv run python -m marigold_pipeline play --drill crash-the-reader --guarantee at-least-once
    uv run python -m marigold_pipeline play --drill crash-the-reader --guarantee at-most-once
    uv run python -m marigold_pipeline play --drill a-reader-joins
    uv run python -m marigold_pipeline play --drill a-broken-message --replay-fixed
    uv run python -m marigold_pipeline play --releases                 # 12:30 a new field; 12:35 a rename, refused
    uv run python -m marigold_pipeline play --releases --cents          # 12:35 cents in amount: the contract
    uv run python -m marigold_pipeline play --releases --cents --replay-fixed

As real programs, on your computer's clock. Use three or four terminals:

    uv run python -m marigold_pipeline read --name reader-1
    uv run python -m marigold_pipeline read --name reader-2
    uv run python -m marigold_pipeline send --speed 60

Look at what they made:

    uv run python -m marigold_pipeline lag
    uv run python -m marigold_pipeline dashboard --minute 12:20
    uv run python -m marigold_pipeline compare
    uv run python -m marigold_pipeline replay --list
    uv run python -m marigold_pipeline replay --fix fixed.json
    uv run python -m marigold_pipeline reset
"""

import argparse
import sys
from datetime import datetime

from compare import tables
from compare.compare import compare, money, report
from drills import plan
from marigold_pipeline import kafka_tools, replay, scripts
from marigold_pipeline.config import COMMIT_EVERY, GUARANTEES, STORE, space
from marigold_pipeline.pipeline import Run, play
from marigold_pipeline.store import make_tables

DAY = "2026-11-27"
NOT_RUNNING = (
    "Kafka does not answer on localhost:9192.\n"
    "Start it from the project folder:  docker compose --profile m4 up -d\n"
    "Then wait about twenty seconds, and try again."
)


def run_report(run: Run) -> str:
    """What one run of `play` did, as the text the command prints."""
    lines = [f"pipeline: {run.describe()}", f"drill:    {run.drill.title}", ""]
    lines.append(f"  sent by the phones           {run.sent:>5}")
    lines.append(f"  counted by the readers       {run.counted:>5}")
    lines.append(f"  readers started              {run.starts:>5}   crashed {run.crashes}")
    lines.append(f"  seen again, not counted      {run.seen_again:>5}   its id was already in the store")
    lines.append(f"  set aside                    {run.set_aside:>5}   in the dead-letter queue, with the reason" + (f". {run.replayed} fixed and sent again" if run.replayed else ""))
    for reason, n in run.reasons.items():
        lines.append(f"      {n:>5}  {reason}")
    if run.refused:
        lines.append(f"  refused by the registry      version {', '.join(map(str, run.refused))}: the release was stopped, no message was sent in it")
    if run.moved:
        lines.append(f"  moved to the new reader      partition {', '.join(map(str, run.moved))}")
    lines.append(f"  never counted                {run.never_counted:>5}   exact: the run knows every message it sent")
    lines.append(f"  counted a second time        {run.counted_again:>5}   exact. The payment the app sends twice is one payment")
    lines.append(f"  wallets seen below zero      {len(run.below_zero):>5}" + "".join(f"   {w}: {money(c)}" for w, c in run.below_zero.items()))
    return "\n".join(lines) + "\n\n" + report(run.result)


def _moment(text: str | None) -> datetime | None:
    return datetime.fromisoformat(f"{DAY}T{text}") if text else None


def lag_report(where) -> str:
    rows = kafka_tools.lag(where)
    lines = [f"lag of group {where.group} on topic {where.topic}", "", "  partition   log ends at   committed   lag"]
    lines += [f"  {r['partition']:>9}   {r['end']:>11}   {r['committed']:>9}   {r['lag']:>3}" for r in rows]
    lines.append(f"  {'all':>9}   {sum(r['end'] for r in rows):>11}   {sum(r['committed'] for r in rows):>9}   {sum(r['lag'] for r in rows):>3}")
    return "\n".join(lines)


def _dashboard(where, minute: str | None) -> None:
    made = tables.read_postgres(STORE, where.schema)
    rows = sorted(made["money_per_minute"].items())
    rows = [(cell, row) for cell, row in rows if cell[0].endswith(minute)] if minute else rows[-10:]
    print("money_per_minute" + (f", minute {minute}" if minute else ", the last 10 rows"))
    for (when, category), row in rows:
        print(f"  {when[-5:]}  {category:<11} {row['payments']:>3} paid  {money(row['amount_cents']):>10}")
    if not rows:
        print("  no rows")
    wallets = made["wallet_balance"]
    print(f"wallet_balance: {len(wallets)} wallets, {sum(w['transactions'] for w in wallets.values())} transactions counted")
    print("The same tables are on the Grafana board: http://localhost:3050")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="marigold_pipeline", description=__doc__.splitlines()[0])
    parser.add_argument("--space", help="the name of the run: its topics, its group and its schema and its registry subject. Default m4")
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("play", help="play the stream on its own clock")
    p.add_argument("--no-key", action="store_true", help="send with no key")
    p.add_argument("--drill", choices=sorted(plan.DRILLS), default="none")
    p.add_argument("--commit-every", type=int, default=COMMIT_EVERY)
    p.add_argument("--guarantee", choices=GUARANTEES, default="exactly-once")
    p.add_argument("--replay-fixed", action="store_true", help="at the end, send the fixed messages back from the dead-letter queue")
    p.add_argument("--releases", action="store_true", help="the app's two releases: a new field at 12:30, a rename at 12:35")
    p.add_argument("--cents", action="store_true", help="with --releases: at 12:35 the app sends cents in amount instead")
    p.add_argument("--rows", type=int, default=6)

    s = commands.add_parser("send", help="the sender, as a real program")
    s.add_argument("--speed", type=float, default=60.0)
    s.add_argument("--from", dest="start", help="such as 12:14")
    s.add_argument("--until", help="such as 12:19")
    s.add_argument("--rate", type=float, help="load: messages per second")
    s.add_argument("--seconds", type=float, default=5.0)
    s.add_argument("--no-key", action="store_true")
    s.add_argument("--quiet", action="store_true")

    r = commands.add_parser("read", help="a reader, as a real program. Start several")
    r.add_argument("--name", default="reader-1")
    r.add_argument("--commit-every", type=int, default=COMMIT_EVERY)
    r.add_argument("--partition", type=int, help="read this one partition, and do not join the group")
    r.add_argument("--crash-at", help="crash between the two lines at this transaction_id")
    r.add_argument("--stop-when-idle", type=float, help="stop after this many seconds with nothing new")
    r.add_argument("--trace", help="write the id and the time of every counted transaction to this file")
    r.add_argument("--guarantee", choices=GUARANTEES, default="exactly-once")

    commands.add_parser("lag", help="how far behind the readers are, per partition")
    d = commands.add_parser("dashboard", help="print the dashboard's tables")
    d.add_argument("--minute", help="such as 12:20")
    c = commands.add_parser("compare", help="hold the dashboard against the answer key")
    c.add_argument("--rows", type=int, default=6)
    commands.add_parser("reset", help="empty topics, no committed offsets, empty tables")
    q = commands.add_parser("replay", help="the dead-letter queue: list it, or send a fixed message back")
    q.add_argument("--list", action="store_true")
    q.add_argument("--fix", help="a file with one fixed message, as JSON")

    args = parser.parse_args(argv)
    where = space(args.space)
    if not kafka_tools.is_up():
        print(NOT_RUNNING)
        return 2

    if args.command == "play":
        run = play(not args.no_key, plan.get(args.drill), args.commit_every, where=where, guarantee=args.guarantee, replay_fixed=args.replay_fixed, releases=args.releases, cents=args.cents)
        print(run_report(run))
    elif args.command == "send":
        if not kafka_tools.topic_exists(where.topic):
            kafka_tools.make_topic(where.topic)
        scripts.send(where, args.speed, _moment(args.start), _moment(args.until), args.rate, args.seconds, not args.no_key, quiet=args.quiet)
    elif args.command == "read":
        if not kafka_tools.topic_exists(where.topic):
            kafka_tools.make_topic(where.topic)
        make_tables(STORE, where.schema)
        return scripts.read(where, args.name, args.commit_every, args.partition, args.crash_at, args.stop_when_idle, args.trace, args.guarantee)
    elif args.command == "lag":
        print(lag_report(where))
    elif args.command == "dashboard":
        _dashboard(where, args.minute)
    elif args.command == "compare":
        result = compare(tables.read_postgres(STORE, where.schema))
        print(report(result, args.rows))
        return 0 if result["equal"] else 1
    elif args.command == "replay":
        if args.fix:
            with open(args.fix, encoding="utf-8") as fixed:
                event = replay.send_fixed(where, fixed.read())
            print(f"Sent {event['transaction_id']} to {where.topic} again. It is counted once, however often it is sent.")
        else:
            print(replay.listing(where))
    elif args.command == "reset":
        kafka_tools.reset(where)
        make_tables(STORE, where.schema, empty=True)
        print(f"Empty again: topic {where.topic}, group {where.group}, schema {where.schema}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
