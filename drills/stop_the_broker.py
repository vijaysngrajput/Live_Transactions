"""Drill: stop a Kafka broker while the stream is playing.

    uv run python -m drills.stop_the_broker --milestone 2

Broker 2 holds a second copy of every partition, and leads some of them. This drill plays the
whole stream fast, stops broker 2 for eight seconds, and starts it again. Three real readers
keep running. It happens on your computer's clock, so it takes about a minute.
"""

import argparse
import sys

from drills import milestones


def run(milestone: int = 2) -> dict:
    return milestones.load(milestone, "marigold_pipeline.measure").stop_a_container("marigold-kafka-2")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--milestone", type=int, default=2)
    args = parser.parse_args(argv)
    found = run(args.milestone)
    print(f"drill: broker 2 was stopped for {found['down_seconds']} seconds while {found['sent']} messages were sent")
    print(f"  readers started again by hand   {found['reader_restarts']}")
    print(f"  lost            {found['lost']:>4}")
    print(f"  counted twice   {found['doubled']:>4}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
