"""Milestone 1 from a terminal. Run these from the milestone's folder.

On the stream's own clock: the whole stream in about a second, the same numbers every time.

    uv run python -m marigold_pipeline play --pipeline direct
    uv run python -m marigold_pipeline play --pipeline direct --drill stop-the-reader
    uv run python -m marigold_pipeline play --pipeline file --drill stop-the-reader
    uv run python -m marigold_pipeline play --pipeline file --save-place after --drill crash-the-reader
    uv run python -m marigold_pipeline play --pipeline file --save-place before --drill crash-the-reader

As two real programs, on your computer's clock. Use two terminals:

    uv run python -m marigold_pipeline read --from file
    uv run python -m marigold_pipeline send --to file --speed 60

Look at what they made:

    uv run python -m marigold_pipeline dashboard --minute 12:20
    uv run python -m marigold_pipeline compare
    uv run python -m marigold_pipeline reset
"""

import argparse
import sys
from datetime import datetime

from compare import tables
from compare.compare import compare, money, report
from drills import plan
from marigold_pipeline import log_file, scripts
from marigold_pipeline.config import PORT, paths
from marigold_pipeline.pipeline import PIPELINES, Run, play

DAY = "2026-11-27"


def run_report(run: Run) -> str:
    """What one run of `play` did, as the text the command prints."""
    lines = [f"pipeline: {run.describe()}", f"drill:    {run.drill.title}", ""]
    lines.append(f"  sent by the phones           {run.sent:>5}")
    if run.pipeline == "direct":
        lines.append(f"  sent while nobody listened   {run.lost_at_the_door:>5}")
    lines.append(f"  counted by the reader        {run.counted:>5}")
    lines.append(f"  reader started               {run.starts:>5}   crashed {run.crashes}")
    return "\n".join(lines) + "\n\n" + report(run.result)


def _moment(text: str | None) -> datetime | None:
    return datetime.fromisoformat(f"{DAY}T{text}") if text else None


def _dashboard(where, minute: str | None) -> None:
    made = tables.read_sqlite(where.database)
    rows = sorted(made["money_per_minute"].items())
    if minute:
        rows = [(cell, row) for cell, row in rows if cell[0].endswith(minute)]
    else:
        rows = rows[-10:]
    print("money_per_minute" + (f", minute {minute}" if minute else ", the last 10 rows"))
    for (when, category), row in rows:
        print(f"  {when[-5:]}  {category:<11} {row['payments']:>3} paid  {money(row['amount_cents']):>10}")
    if not rows:
        print("  no rows")
    wallets = made["wallet_balance"]
    total = sum(w["transactions"] for w in wallets.values())
    print(f"wallet_balance: {len(wallets)} wallets, {total} transactions counted")
    if where.events_file.exists():
        place = log_file.read_place(where.place_file)
        print(f"events file: {log_file.lines_waiting(where.events_file, 0)} lines. "
              f"The reader's saved place is byte {place}: {log_file.lines_waiting(where.events_file, place)} lines behind.")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="marigold_pipeline", description=__doc__.splitlines()[0])
    parser.add_argument("--data", help="the folder for the events file, the place and the database")
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("play", help="play the stream on its own clock")
    p.add_argument("--pipeline", choices=PIPELINES, default="file")
    p.add_argument("--save-place", choices=("after", "before", "never"), default="after")
    p.add_argument("--drill", choices=sorted(plan.DRILLS), default="none")
    p.add_argument("--until", help="stop the stream at this time, such as 12:21")
    p.add_argument("--rows", type=int, default=6)

    s = commands.add_parser("send", help="the sender, as a real program")
    s.add_argument("--to", choices=PIPELINES, default="file")
    s.add_argument("--speed", type=float, default=60.0)
    s.add_argument("--from", dest="start", help="such as 12:14")
    s.add_argument("--until", help="such as 12:19")
    s.add_argument("--rate", type=float, help="load: messages per second")
    s.add_argument("--seconds", type=float, default=5.0)
    s.add_argument("--port", type=int, default=PORT)
    s.add_argument("--quiet", action="store_true")

    r = commands.add_parser("read", help="the reader, as a real program")
    r.add_argument("--from", dest="source", choices=PIPELINES, default="file")
    r.add_argument("--save-place", choices=("after", "before", "never"), default="after")
    r.add_argument("--crash-at", help="crash between the two lines at this transaction_id")
    r.add_argument("--stop-when-idle", type=float, help="stop after this many seconds with nothing new")
    r.add_argument("--trace", help="write the id and the time of every counted transaction to this file")
    r.add_argument("--port", type=int, default=PORT)

    d = commands.add_parser("dashboard", help="print the dashboard's tables")
    d.add_argument("--minute", help="such as 12:20")
    c = commands.add_parser("compare", help="hold the dashboard against the answer key")
    c.add_argument("--rows", type=int, default=6)
    commands.add_parser("reset", help="delete the events file, the place and the database")

    args = parser.parse_args(argv)
    where = paths(args.data)

    if args.command == "play":
        run = play(args.pipeline, args.save_place, plan.get(args.drill), where, _moment(args.until))
        print(run_report(run))
    elif args.command == "send":
        scripts.send(where, args.to, args.speed, _moment(args.start), _moment(args.until),
                     args.rate, args.seconds, args.port, args.quiet)
    elif args.command == "read":
        return scripts.read(where, args.source, args.save_place, args.crash_at,
                            args.stop_when_idle, args.trace, port=args.port)
    elif args.command == "dashboard":
        _dashboard(where, args.minute)
    elif args.command == "compare":
        result = compare(tables.read_sqlite(where.database))
        print(report(result, args.rows))
        return 0 if result["equal"] else 1
    elif args.command == "reset":
        where.reset()
        print(f"Empty again: {where.folder}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
