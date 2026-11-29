"""Drill: stop the reader for ten seconds.

    uv run python -m drills.stop_the_reader --milestone 1 --pipeline direct
    uv run python -m drills.stop_the_reader --milestone 1 --pipeline file
    uv run python -m drills.stop_the_reader --milestone 2

The reader is stopped at 12:20:00 on the stream's clock, and started again at 12:20:10.
Four messages are sent in those ten seconds. The drill plays the whole stream, and prints
what the compare script finds at the end.
"""

import argparse
import sys

from drills import milestones, plan


def run(milestone: int = 1, pipeline: str = "file", save_place: str = "after", folder=None):
    code = milestones.load(milestone)
    if milestone == 1:
        return code.play(pipeline, save_place, plan.stop_the_reader(), folder)
    return code.play(drill=plan.stop_the_reader(), where=folder)  # from milestone 2: Kafka, and all three readers


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=1)
    parser.add_argument("--pipeline", default="file")
    parser.add_argument("--save-place", default="after")
    parser.add_argument("--data", help="milestone 1: the folder the run may use. From milestone 2: the name of its space")
    args = parser.parse_args(argv)
    result = run(args.milestone, args.pipeline, args.save_place, args.data)
    print(milestones.load(args.milestone, "marigold_pipeline.__main__").run_report(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
