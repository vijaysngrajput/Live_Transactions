"""Measure: how many transactions per second can it take before it falls behind?

    uv run python -m drills.load --milestone 1

The sender writes at a steady rate for four seconds. Then the rate is doubled, and doubled
again, until the reader is behind when the sender stops.
"""

import argparse
import json
import sys

from drills import milestones


def run(milestone: int = 1) -> dict:
    return milestones.load(milestone, "marigold_pipeline.measure").load()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=1)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    found = run(args.milestone)
    if args.json:
        print(json.dumps(found))
        return 0
    print("load: a steady rate for a few seconds, then twice as fast")
    for step in found["steps"]:
        state = "keeps up" if step["keeps_up"] else "falls behind"
        print(f"  {step['asked_per_second']:>6} per second   {step['lines_behind']:>6} lines behind at the end   {state}")
    print(f"  holds {found['holds_per_second']} per second" + (
        f", falls behind at {found['falls_behind_at_per_second']}" if found["falls_behind_at_per_second"] else
        ". The sender could not go faster"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
