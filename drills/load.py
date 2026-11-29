"""Measure: how many transactions per second can it take before it falls behind?

    uv run python -m drills.load --milestone 1

The sender writes at a steady rate for four seconds. Then the rate is doubled, and doubled
again, until the reader is behind when the sender stops.
"""

import argparse
import json
import sys

from drills import milestones


def run(milestone: int = 1, readers: int | None = None, drain: bool = False, guarantee: str | None = None) -> dict:
    measure = milestones.load(milestone, "marigold_pipeline.measure")
    if drain:
        more = {"guarantee": guarantee} if guarantee else {}  # from milestone 3: time milestone 2's way of counting too
        return measure.drain(**more) if readers is None else measure.drain(readers, **more)
    return measure.load() if readers is None else measure.load(readers=readers)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=1)
    parser.add_argument("--readers", type=int, help="from milestone 2: how many readers share the partitions")
    parser.add_argument("--drain", action="store_true", help="from milestone 2: fill the topic first, then time the readers")
    parser.add_argument("--guarantee", help="from milestone 3, with --drain: at-least-once times the reader without the id check")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    found = run(args.milestone, args.readers, args.drain, args.guarantee)
    if args.drain and not args.json:
        print(f"backlog: {found['messages']:,} messages were waiting. {found['readers']} reader(s) counted them in {found['seconds']} seconds: {found['per_second']:,} per second")
        return 0
    if args.json:
        print(json.dumps(found))
        return 0
    print("load: a steady rate for a few seconds, then twice as fast")
    for step in found["steps"]:
        state = "keeps up" if step["keeps_up"] else "falls behind"
        behind = step["lines_behind"] if "lines_behind" in step else step["lag"]
        print(f"  {step['asked_per_second']:>6} per second   {behind:>6} behind at the end   {state}")
    print(f"  holds {found['holds_per_second']} per second" + (
        f", falls behind at {found['falls_behind_at_per_second']}" if found["falls_behind_at_per_second"] else
        ". The sender could not go faster"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
