"""Drill: crash the reader between its two lines.

    uv run python -m drills.crash_the_reader --milestone 1 --save-place after
    uv run python -m drills.crash_the_reader --milestone 1 --save-place before
    uv run python -m drills.crash_the_reader --milestone 2

For every transaction the reader does two things: it counts the transaction, and it saves
its place. This drill stops the reader between the two, three times: once on a top-up, once
on a payment, once on a refund. Each time the reader is started again at once.

A real crash picks its own moment. A drill picks it for us, so everybody gets the same numbers.
"""

import argparse
import sys

from drills import milestones, plan


def run(milestone: int = 1, save_place: str = "after", folder=None):
    code = milestones.load(milestone)
    if milestone == 1:
        return code.play("file", save_place, plan.crash_the_reader(), folder)
    return code.play(drill=plan.crash_the_reader(), where=folder)  # from milestone 2: count, then commit every 50


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=1)
    parser.add_argument("--save-place", default="after")
    parser.add_argument("--data", help="milestone 1: the folder the run may use. From milestone 2: the name of its space")
    args = parser.parse_args(argv)
    result = run(args.milestone, args.save_place, args.data)
    print(milestones.load(args.milestone, "marigold_pipeline.__main__").run_report(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
