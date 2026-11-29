"""Drill: stop the store while the stream is playing.

    uv run python -m drills.stop_the_store --milestone 2
    uv run python -m drills.stop_the_store --milestone 3

The store is Postgres. This drill plays the whole stream fast, stops Postgres, and starts it
again: for eight seconds in milestone 2, for twenty from milestone 3, as the planted case says.
In milestone 2 a reader that cannot write crashes, and it is started again by hand, as an
operator would. From milestone 3 a reader waits and tries again. It happens on your computer's
clock, so it takes about a minute.
"""

import argparse
import sys

from drills import milestones


def run(milestone: int = 2) -> dict:
    return milestones.load(milestone, "marigold_pipeline.measure").stop_a_container("marigold-store")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=2)
    args = parser.parse_args(argv)
    found = run(args.milestone)
    print(f"drill: the store was stopped for {found['down_seconds']} seconds while {found['sent']} messages were sent")
    print(f"  readers started again by hand   {found['reader_restarts']}")
    print(f"  lost            {found['lost']:>4}")
    print(f"  counted twice   {found['doubled']:>4}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
