"""The scorecard, from a terminal. See build.py."""

import argparse
import sys

from scorecard import build


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="scorecard", description="Measure a milestone, and build the scorecard page.")
    commands = parser.add_subparsers(dest="command", required=True)
    measure = commands.add_parser("measure")
    measure.add_argument("--milestone", type=int, required=True)
    measure.add_argument("--quick", action="store_true", help="for a test: the freshness run is played faster")
    page = commands.add_parser("page")
    page.add_argument("--check", action="store_true")
    commands.add_parser("show")
    args = parser.parse_args(argv)

    if args.command == "measure":
        if not args.quick:
            print("Measuring. The freshness run plays five minutes of the stream at real speed, so this takes about six minutes.")
        build.measure(args.milestone, args.quick)
        print(f"Wrote {build.JSON_FILE.name}.")
        if build.PAGE.exists():
            build.write_page()
            print(f"Wrote {build.PAGE.name}.")
    elif args.command == "page":
        if args.check:
            if build.load_json().get("milestones") != build.milestones() or build.page_data() != build.load_json():
                print("scorecard.html is out of date. Run: uv run python -m scorecard page")
                return 1
            print("scorecard.html is up to date.")
        else:
            if build.refresh_words():
                print(f"Wrote {build.JSON_FILE.name}: the words of each milestone.")
            build.write_page()
            print(f"Wrote {build.PAGE.name}.")
    if args.command in ("measure", "show"):
        card = build.load_json()
        for row in card["rows"]:
            empty = "not reached: it kept up at every step" if row["name"] == "falls_behind_at" else "not a drill yet"
            value = empty if row["value"] is None else f"{row['value']} {row['unit']}"
            mark = " (estimate)" if row["kind"] == "estimate" else ""
            print(f"  M{row['milestone']}  {row['factor']:<9} {row['label']:<70} {value}{mark}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
