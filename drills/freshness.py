"""Measure: how old is a number when the dashboard can read it?

    uv run python -m drills.freshness --milestone 1

It plays five minutes of the stream at real speed, so it takes five minutes.
For a quick look, play faster: --speed 20. Only a run at speed 1 goes on the scorecard.
"""

import argparse
import json
import sys

from drills import milestones


def run(milestone: int = 1, speed: float = 1.0) -> dict:
    return milestones.load(milestone, "marigold_pipeline.measure").freshness(speed=speed)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=1)
    parser.add_argument("--speed", type=float, default=1.0)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    found = run(args.milestone, args.speed)
    if args.json:
        print(json.dumps(found))
        return 0
    print(f"freshness: the stream from {found['from']} to {found['to']}, {found['transactions']} transactions")
    print(f"  the middle value           {found['middle_seconds']:>8.2f} seconds")
    print(f"  the slowest 1 in 100       {found['slowest_1_in_100_seconds']:>8.2f} seconds")
    print(f"  the slowest of all         {found['slowest_seconds']:>8.2f} seconds")
    if found["speed"] != 1:
        print(f"  played {found['speed']:g} times faster than real: not a number for the scorecard")
    return 0


if __name__ == "__main__":
    sys.exit(main())
