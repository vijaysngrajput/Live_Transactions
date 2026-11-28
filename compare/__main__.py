"""The compare script: is the dashboard right?

    uv run python -m compare --sqlite data/m1/dashboard.db           the three counts
    uv run python -m compare --sqlite data/m1/dashboard.db --rows 20  and more of the rows that differ

It exits with code 0 when the dashboard equals the answer key, and with 1 when it does not.
"""

import argparse
import sys

from compare import tables
from compare.compare import compare, report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="compare", description=__doc__.splitlines()[0])
    parser.add_argument("--sqlite", required=True, help="the SQLite file that holds the dashboard's tables")
    parser.add_argument("--rows", type=int, default=6, help="how many differing rows to print")
    args = parser.parse_args(argv)
    result = compare(tables.read_sqlite(args.sqlite))
    print(report(result, args.rows))
    return 0 if result["equal"] else 1


if __name__ == "__main__":
    sys.exit(main())
