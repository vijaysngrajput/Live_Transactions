"""See it work in two minutes. No Docker.

    uv run python try_it.py              milestone 1's two scripts, and a reader that crashes
    uv run python try_it.py --finished   the same stream through the finished logic

Nothing needs to be running. The fixed stream is played on its own clock, so the 90 minutes
of Marigold Pay's lunchtime take a few seconds. Everything a run makes is in data/try_it/.
"""

import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent
FOLDER = PROJECT_DIR / "data" / "try_it"
MILESTONE_1 = PROJECT_DIR / "src" / "milestone_1_two_scripts"


def main() -> int:
    finished = "--finished" in sys.argv[1:]
    sys.path.insert(0, str(MILESTONE_1))
    sys.path.insert(0, str(PROJECT_DIR))

    from compare.compare import three_counts
    from drills import plan
    from generator.catalog import money
    from generator.generate import transactions

    all_of_them = transactions()
    paid = sum(t.amount_cents for t in all_of_them if t.kind == "payment")
    print("Marigold Pay, a wallet app. Friday 27 November 2026, 11:30 to 13:00.")
    print(f"phones:  {len(all_of_them):,} transactions sent. {money(paid)} paid in shops.")
    print()

    if finished:
        from pipeline_live import finished as done

        run = done.play((plan.stop_the_reader(), plan.crash_the_reader()), FOLDER / "finished")
        print("The finished logic. The reader was stopped for ten seconds, and it crashed three times.")
        print(f"  reader started {run['starts']} times, crashed {run['crashes']} times")
        print(f"  {three_counts(run['result'])}")
        print()
        if run["result"]["equal"]:
            print("The dashboard equals the answer key: every minute, and every wallet.")
        print("Three rules do it. The same transaction twice changes nothing. The count and the")
        print("place are saved together. A payment belongs to the minute it happened in.")
        print("The seven milestones build them, one fault at a time:  README.md")
        return 0

    from marigold_pipeline.pipeline import play

    crash = plan.crash_the_reader()
    print("Two scripts and a file between them. A sender writes each transaction to the file.")
    print("A reader follows the file. For every transaction it does two things:")
    print("it counts it, and it saves its place. The reader crashed three times, between the two.")
    print()
    first = play("file", "before", crash, FOLDER / "place_first")
    then = play("file", "after", crash, FOLDER / "count_first")
    print(f"  the reader saves its place, then counts    {three_counts(first.result)}")
    print(f"  the reader counts, then saves its place    {three_counts(then.result)}")
    print()
    print("The same two lines, in the other order. Both dashboards are wrong.")
    print("Which line of the reader would you move to fix it?")
    print()
    print("Milestone 1 finds out:  src/milestone_1_two_scripts/README.md")
    print("See all three numbers at zero:  uv run python try_it.py --finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
