"""Milestone 6 from a terminal. Run these from the milestone's folder.

First, from the project folder:  docker compose --profile m6 up -d
The first time, Docker builds the Flink image with Python in it: a few minutes.

The stream, through the Flink job in the cluster, at thirty times real speed: about three and a half minutes.

    uv run python -m marigold_pipeline play
    uv run python -m marigold_pipeline play --trust-clock                          # no clock rule
    uv run python -m marigold_pipeline play --drill stop-with-a-savepoint          # a planned stop, and a new job from the savepoint
    uv run python -m marigold_pipeline play --drill kill-the-taskmanager           # Flink restarts from its last checkpoint
    uv run python -m marigold_pipeline play --drill a-quiet-partition              # partition 0 is quiet for ten minutes
    uv run python -m marigold_pipeline play --drill a-quiet-partition --no-idle    # ... and the watermark waits for it
    uv run python -m marigold_pipeline play --drill a-payment-before-its-top-up    # held until the top-up arrives
    uv run python -m marigold_pipeline play --drill a-payment-before-its-top-up --no-hold

Look at what it made:

    uv run python -m marigold_pipeline jobs                   # the jobs on the cluster; the Flink screen is http://localhost:8081
    uv run python -m marigold_pipeline late                   # the late payments, kept and counted
    uv run python -m marigold_pipeline compare
    uv run python -m marigold_pipeline reset
"""

import argparse
import sys

from compare import tables
from compare.compare import compare, money, report
from marigold_pipeline import flink, kafka_tools, objectstore
from marigold_pipeline.config import STORE, space
from marigold_pipeline.pipeline import DRILLS, SPEED, Run, play
from marigold_pipeline.store import make_tables, recorded

NOT_RUNNING = (
    "Kafka, the object store or the Flink cluster does not answer.\n"
    "Start them from the project folder:  docker compose --profile m6 up -d\n"
    "Then wait about thirty seconds, and try again. The Flink screen is http://localhost:8081"
)


def run_report(run: Run) -> str:
    lines = ["pipeline: one Flink job, one event at a time, a watermark per partition" + (", NO clock rule" if run.trust_clock else "") + ("" if run.hold else ", NO hold"),
             f"drill:    {DRILLS[run.drill]}", ""]  # fmt: skip
    lines.append(
        f"  sent by the phones           {run.sent:>5}   in {run.seconds} s, {SPEED} times real speed"
    )
    lines.append(
        f"  late, kept and counted       {len(run.late):>5}   older than the watermark when they arrived"
    )
    lines.append(
        f"  clocks corrected             {len(run.corrected):>5}   counted at the time they were sent"
    )
    lines.append(f"  set aside                    {run.set_aside:>5}   in the dead-letter queue")
    lines.append(
        f"  checkpoints completed        {run.checkpoints.get('completed', 0):>5}   restarts {run.restarts}"
    )
    if run.savepoint:
        lines.append(f"  savepoint                    {run.savepoint}")
    if run.held:
        lines.append(
            f"  held back, then sent at once {len(run.held):>5}   partition 0, 12:40 to 12:50. Minutes closed meanwhile: {run.closed_while_quiet}"
        )
    lines.append(
        f"  wallets seen below zero      {len(run.below_zero):>5}"
        + "".join(f"   {w}: {money(c)}" for w, c in run.below_zero.items())
    )
    return "\n".join(lines) + "\n\n" + report(run.result)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="marigold_pipeline", description=__doc__.splitlines()[0])
    parser.add_argument(
        "--space",
        help="the name of the run: its topics, its schema, its registry subject and its checkpoints. Default m6",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("play", help="play the stream through the Flink job")
    p.add_argument("--drill", choices=sorted(DRILLS), default="none")
    p.add_argument("--trust-clock", action="store_true", help="believe every phone's clock")
    p.add_argument(
        "--no-hold", action="store_true", help="count a payment at once, even before its top-up"
    )
    p.add_argument(
        "--no-idle", action="store_true", help="never stop waiting for a quiet partition"
    )
    p.add_argument("--rows", type=int, default=6)
    commands.add_parser("jobs", help="the jobs on the Flink cluster")
    commands.add_parser("late", help="the late payments the job kept, and the clocks it corrected")
    c = commands.add_parser("compare", help="hold the dashboard against the answer key")
    c.add_argument("--rows", type=int, default=6)
    commands.add_parser("reset", help="cancel the job, empty topics, no checkpoints, empty tables")

    args = parser.parse_args(argv)
    where = space(args.space)
    if not kafka_tools.is_up() or not objectstore.is_up() or not flink.is_up():
        print(NOT_RUNNING)
        return 2
    if args.command == "play":
        run = play(
            where,
            drill=args.drill,
            trust_clock=args.trust_clock,
            hold=not args.no_hold,
            idle=not args.no_idle,
            say=print,
        )
        print(run_report(run))
    elif args.command == "jobs":
        for job in flink.running(""):
            print(f"  {job['jid']}  {job['name']:<24} {job['state']}")
        print("The Flink screen: http://localhost:8081")
    elif args.command == "late":
        for table in ("late_events", "corrected_clocks"):
            rows = recorded(STORE, where.schema, table)
            print(f"{table}: {len(rows)}")
            for row in rows[:20]:
                print("  ", row)
    elif args.command == "compare":
        result = compare(tables.read_postgres(STORE, where.schema))
        print(report(result, args.rows))
        return 0 if result["equal"] else 1
    elif args.command == "reset":
        flink.cancel_all(f"marigold {where.name}")
        kafka_tools.reset(where)
        objectstore.forget(where)
        make_tables(STORE, where.schema, empty=True)
        print(f"Empty again: topic {where.topic}, schema {where.schema}, checkpoints {where.name}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
