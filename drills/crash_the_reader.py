"""Drill: crash the reader between its two lines.

    uv run python -m drills.crash_the_reader --milestone 1 --save-place after
    uv run python -m drills.crash_the_reader --milestone 1 --save-place before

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
    return code.play("file", save_place, plan.crash_the_reader(), folder)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=1)
    parser.add_argument("--save-place", default="after")
    parser.add_argument("--data", help="the folder the run may use")
    args = parser.parse_args(argv)
    result = run(args.milestone, args.save_place, args.data)
    print(milestones.load(args.milestone, "marigold_pipeline.__main__").run_report(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
