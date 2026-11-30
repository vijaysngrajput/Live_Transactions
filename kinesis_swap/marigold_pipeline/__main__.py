"""Milestone 3's pipeline on Kinesis, from a terminal. Run these from the folder kinesis_swap/.

First, from the project folder:  docker compose --profile m5 up -d
(it starts Postgres, the schema registry and the emulator, Floci, which gives Kinesis and DynamoDB)

On the stream's own clock: the whole stream in a few seconds, the same numbers every time.

    uv run python -m marigold_pipeline play
    uv run python -m marigold_pipeline play --drill crash-the-reader
    uv run python -m marigold_pipeline play --drill crash-the-reader --guarantee at-least-once
    uv run python -m marigold_pipeline play --drill a-reader-joins
    uv run python -m marigold_pipeline play --drill a-broken-message --replay-fixed
    uv run python -m marigold_pipeline play --drill split-a-shard

As real programs, on your computer's clock. Use three or four terminals:

    uv run python -m marigold_pipeline read --name reader-1
    uv run python -m marigold_pipeline read --name reader-2
    uv run python -m marigold_pipeline send --speed 60

Look at what they made, and measure everything for the page:

    uv run python -m marigold_pipeline leases
    uv run python -m marigold_pipeline dlq
    uv run python -m marigold_pipeline compare
    uv run python -m marigold_pipeline measure
    uv run python -m marigold_pipeline engines spark
    uv run python -m marigold_pipeline page --check
"""

import argparse
import importlib.util
import sys

from compare import tables
from compare.compare import compare, money, report
from marigold_pipeline import kinesis_tools
from marigold_pipeline.config import COMMIT_EVERY, GUARANTEES, STORE, space
from marigold_pipeline.pipeline import DRILLS, Run, lease_rows, play

NOT_RUNNING = (
    "The emulator does not answer on localhost:4566.\n"
    "Start it from the project folder:  docker compose --profile m5 up -d\n"
    "Then wait a few seconds, and try again."
)


def run_report(run: Run) -> str:
    """What one run of `play` did, as the text the command prints."""
    lines = [f"pipeline: {run.describe()}", f"drill:    {run.drill.title}", ""]
    lines.append(f"  sent by the phones           {run.sent:>5}")
    lines.append(f"  counted by the readers       {run.counted:>5}")
    lines.append(f"  readers started              {run.starts:>5}   crashed {run.crashes}")
    lines.append(f"  seen again, not counted      {run.seen_again:>5}   its id was already in the store")
    lines.append(f"  set aside                    {run.set_aside:>5}   in the dead-letter stream, with the reason" + (f". {run.replayed} fixed and sent again" if run.replayed else ""))
    if run.moved:
        lines.append(f"  moved to the new reader      {', '.join(run.moved)}")
    if run.split:
        lines.append(f"  split                        {run.split['parent']} into {' and '.join(run.split['children'])}")
    lines.append(f"  never counted                {run.never_counted:>5}   exact: the run knows every message it sent")
    lines.append(f"  counted a second time        {run.counted_again:>5}   exact. The payment the app sends twice is one payment")
    lines.append(f"  order broken, per wallet     {run.order_breaks:>5}   a wallet's transaction counted before one it sent earlier")
    lines.append(f"  wallets seen below zero      {len(run.below_zero):>5}" + "".join(f"   {w}: {money(c)}" for w, c in run.below_zero.items()))
    return "\n".join(lines) + "\n\n" + report(run.result)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="marigold_pipeline", description=__doc__.splitlines()[0])
    parser.add_argument("--space", help="the name of the run: its streams, its lease table and its schema. Default k_pages")
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("play", help="play the stream on its own clock")
    p.add_argument("--drill", choices=sorted(DRILLS), default="none")
    p.add_argument("--commit-every", type=int, default=COMMIT_EVERY)
    p.add_argument("--guarantee", choices=GUARANTEES, default="exactly-once")
    p.add_argument("--replay-fixed", action="store_true", help="at the end, send the fixed message back from the dead-letter stream")
    p.add_argument("--children-first", action="store_true", help="split-a-shard only: read the children at once, to see order break")
    p.add_argument("--rows", type=int, default=6)

    s = commands.add_parser("send", help="the sender, as a real program")
    s.add_argument("--speed", type=float, default=60.0)

    r = commands.add_parser("read", help="a reader, as a real program. Start several")
    r.add_argument("--name", default="reader-1")
    r.add_argument("--commit-every", type=int, default=COMMIT_EVERY)
    r.add_argument("--stop-when-idle", type=float, help="stop after this many seconds with nothing new")
    r.add_argument("--guarantee", choices=GUARANTEES, default="exactly-once")

    commands.add_parser("leases", help="the lease table: which reader has which shard, and its checkpoint")
    commands.add_parser("dlq", help="the dead-letter stream: what was set aside, and why")
    c = commands.add_parser("compare", help="hold the dashboard against the answer key")
    c.add_argument("--rows", type=int, default=6)
    commands.add_parser("reset", help="empty streams, no leases, empty tables")
    commands.add_parser("measure", help="measure every run for the page, and write results.json")
    e = commands.add_parser("engines", help="run milestone 5's or 6's job on Kinesis")
    e.add_argument("engine", choices=("spark", "flink"))
    g = commands.add_parser("page", help="write the page's data block from results.json")
    g.add_argument("--check", action="store_true", help="only say whether the page is up to date")

    args = parser.parse_args(argv)
    where = space(args.space)
    if args.command == "page":
        from marigold_pipeline import page_data

        return page_data.main(["--check"] if args.check else [])
    if not kinesis_tools.is_up():
        print(NOT_RUNNING)
        return 2

    if args.command == "play":
        run = play(args.drill, where, args.guarantee, args.commit_every, replay_fixed=args.replay_fixed, parent_first=not args.children_first)
        print(run_report(run))
    elif args.command == "send":
        if not kinesis_tools.stream_exists(where.stream):
            kinesis_tools.reset(where)
        from marigold_pipeline import scripts

        scripts.send(where, args.speed)
    elif args.command == "read":
        if not kinesis_tools.stream_exists(where.stream):
            kinesis_tools.reset(where)
        from marigold_pipeline import scripts
        from marigold_pipeline.store import make_tables

        make_tables(STORE, where.schema)
        return scripts.read(where, args.name, args.commit_every, args.stop_when_idle, args.guarantee)
    elif args.command == "leases":
        print(f"lease table {where.leases}\n\n  shard                   owner       checkpoint")
        for row in lease_rows(where):
            print(f"  {row['shard']:<22}  {row['owner'] or '-':<10}  {row['checkpoint']}")
    elif args.command == "dlq":
        found = kinesis_tools.dead_letters(where)
        print(f"{len(found)} message(s) in {where.dlq}" + (":" if found else "."))
        for n, m in enumerate(found, 1):
            print(f"  {n}. {m['reason']}   from {m['shard_id']}, sequence {m['sequence_number']}, set aside at {m['set_aside_at']}")
    elif args.command == "compare":
        result = compare(tables.read_postgres(STORE, where.schema))
        print(report(result, args.rows))
        return 0 if result["equal"] else 1
    elif args.command == "reset":
        kinesis_tools.reset(where)
        print(f"Empty again: streams {where.stream} and {where.dlq}, lease table {where.leases}, schema {where.schema}")
    elif args.command == "measure":
        from marigold_pipeline import measure

        measure.measure()
        print(f"Written: {measure.RESULTS}")
    elif args.command == "engines":
        if importlib.util.find_spec("marigold_pipeline.engines") is None:
            print("The engines are not here yet: marigold_pipeline/engines.py is missing.")
            return 2
        from marigold_pipeline import engines

        return engines.main([args.engine])
    return 0


if __name__ == "__main__":
    sys.exit(main())
