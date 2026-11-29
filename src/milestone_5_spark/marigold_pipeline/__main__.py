"""Milestone 5 from a terminal. Run these from the milestone's folder.

First, from the project folder:  docker compose --profile m5 up -d

On the stream's own clock: the whole stream, five minutes at a time, the same numbers every time.
Spark starts first, which takes a little while.

    uv run python -m marigold_pipeline play
    uv run python -m marigold_pipeline play --naive-clock              # no clock rule: one wrong clock moves time
    uv run python -m marigold_pipeline play --drill stop-the-job       # stopped at 12:20, started from its checkpoint
    uv run python -m marigold_pipeline play --drill crash-a-write      # a write fails half way, the batch is written again
    uv run python -m marigold_pipeline play --drill a-broken-message   # one message has no schema at all

As real programs, on your computer's clock. Use two terminals:

    uv run python -m marigold_pipeline run                             # the Spark job, a batch every two seconds
    uv run python -m marigold_pipeline send --speed 60

Look at what they made:

    uv run python -m marigold_pipeline dashboard --minute 12:18
    uv run python -m marigold_pipeline compare
    uv run python -m marigold_pipeline aside                           # the dead-letter queue, with reasons
    uv run python -m marigold_pipeline checkpoints                     # what the job keeps in the object store
    uv run python -m marigold_pipeline reset
"""

import argparse
import sys
from datetime import datetime

from compare import tables
from compare.compare import compare, money, report
from marigold_pipeline import kafka_tools, objectstore, scripts
from marigold_pipeline.config import STORE, WATERMARK, space
from marigold_pipeline.pipeline import DRILLS, Run, play
from marigold_pipeline.store import make_tables

DAY = "2026-11-27"
NOT_RUNNING = (
    "Kafka does not answer on localhost:9192, or the object store on localhost:4566.\n"
    "Start them from the project folder:  docker compose --profile m5 up -d\n"
    "Then wait about twenty seconds, and try again."
)


def run_report(run: Run) -> str:
    """What one run of `play` did, as the text the command prints."""
    lines = [
        f"pipeline: one Spark job, event time, a watermark of {WATERMARK}"
        + ("" if run.guard_clock else ", NO clock rule"),
        f"drill:    {DRILLS[run.drill]}",
        "",
    ]
    lines.append(f"  sent by the phones           {run.sent:>5}")
    lines.append(f"  micro-batches of minutes     {run.batches:>5}")
    lines.append(
        f"  job started again            {run.restarts:>5}   from its checkpoint in the object store"
    )
    lines.append(
        f"  set aside                    {sum(run.set_aside.values()):>5}   in the dead-letter queue, with the reason"
    )
    for reason, n in run.set_aside.items():
        lines.append(f"      {n:>5}  {reason}")
    if run.held:
        lines.append(
            f"  held back, then sent at once {len(run.held):>5}   partition 0's messages of 12:40 to 12:50, sent at 12:50"
        )
    last = run.watermarks[-1] if run.watermarks else (None, None)
    lines.append(
        f"  the watermark at the end     {str(last[1])[11:16] if last[1] else '-':>5}   when the stream's clock reached {_later(last[0], 5)}"
    )
    jump = next(((m, w) for m, w in run.watermarks if w and w[11:16] > _later(m, 10)), None)
    if jump:
        lines.append(
            f"  the watermark ran ahead      {jump[1][11:16]:>5}   at {_later(jump[0], 5)} on the stream's clock: everything older was dropped"
        )
    return "\n".join(lines) + "\n\n" + report(run.result)


def _later(hhmm: str, minutes: int) -> str:
    h, m = map(int, hhmm.split(":"))
    m += minutes
    return f"{h + m // 60:02d}:{m % 60:02d}"


def _moment(text: str | None) -> datetime | None:
    return datetime.fromisoformat(f"{DAY}T{text}") if text else None


def _dashboard(where, minute: str | None) -> None:
    made = tables.read_postgres(STORE, where.schema)
    rows = sorted(made["money_per_minute"].items())
    rows = [(cell, row) for cell, row in rows if cell[0].endswith(minute)] if minute else rows[-10:]
    print(
        "money_per_minute, by the minute the payment happened"
        + (f", minute {minute}" if minute else ", the last 10 rows")
    )
    for (when, category), row in rows:
        print(
            f"  {when[-5:]}  {category:<11} {row['payments']:>3} paid  {money(row['amount_cents']):>10}"
        )
    if not rows:
        print("  no rows")
    wallets = made["wallet_balance"]
    print(
        f"wallet_balance: {len(wallets)} wallets, {sum(w['transactions'] for w in wallets.values())} transactions counted"
    )
    print("The same tables are on the Grafana board: http://localhost:3050")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="marigold_pipeline", description=__doc__.splitlines()[0])
    parser.add_argument(
        "--space",
        help="the name of the run: its topics, its schema, its registry subject and its checkpoints. Default m5",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("play", help="play the stream on its own clock, through the Spark job")
    p.add_argument("--drill", choices=sorted(DRILLS), default="none")
    p.add_argument(
        "--naive-clock",
        action="store_true",
        help="switch the clock rule off: one phone's wrong clock moves the watermark",
    )
    p.add_argument("--rows", type=int, default=6)
    p.add_argument("--quiet", action="store_true", help="do not print each five minutes")

    commands.add_parser("run", help="the Spark job, on your computer's clock, until Ctrl+C")
    s = commands.add_parser("send", help="the sender, as a real program")
    s.add_argument("--speed", type=float, default=60.0)
    s.add_argument("--from", dest="start", help="such as 12:14")
    s.add_argument("--until", help="such as 12:19")

    d = commands.add_parser("dashboard", help="print the dashboard's tables")
    d.add_argument("--minute", help="such as 12:18")
    c = commands.add_parser("compare", help="hold the dashboard against the answer key")
    c.add_argument("--rows", type=int, default=6)
    commands.add_parser("aside", help="the dead-letter queue: every message set aside, and why")
    commands.add_parser(
        "checkpoints", help="the files of the job's checkpoints in the object store"
    )
    commands.add_parser("reset", help="empty topics, no checkpoints, empty tables")

    args = parser.parse_args(argv)
    where = space(args.space)
    if not kafka_tools.is_up() or not objectstore.is_up():
        print(NOT_RUNNING)
        return 2

    if args.command == "play":
        run = play(
            where,
            guard_clock=not args.naive_clock,
            drill=args.drill,
            say=(lambda *a: None) if args.quiet else print,
        )
        print(run_report(run))
    elif args.command == "run":
        return scripts.run_job(where)
    elif args.command == "send":
        scripts.send(where, args.speed, _moment(args.start), _moment(args.until))
    elif args.command == "dashboard":
        _dashboard(where, args.minute)
    elif args.command == "compare":
        result = compare(tables.read_postgres(STORE, where.schema))
        print(report(result, args.rows))
        return 0 if result["equal"] else 1
    elif args.command == "aside":
        found = kafka_tools.dead_letters(where)
        print(f"{len(found)} messages in {where.dlq}")
        for row in found:
            print(
                f"  partition {row.get('partition', '?')}, offset {row.get('offset', '?')}, key {row['key'] or '-'}: {row.get('reason', '?')}"
            )
    elif args.command == "checkpoints":
        keys = objectstore.objects(where.name + "/")
        print(f"{len(keys)} files under s3a://{objectstore.BUCKET}/{where.name}/")
        for key in keys[:40]:
            print("  " + key)
        if len(keys) > 40:
            print(f"  ... and {len(keys) - 40} more")
    elif args.command == "reset":
        kafka_tools.reset(where)
        objectstore.forget(where)
        make_tables(STORE, where.schema, empty=True)
        print(f"Empty again: topic {where.topic}, schema {where.schema}, checkpoints {where.name}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
