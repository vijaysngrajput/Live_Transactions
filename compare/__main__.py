"""The compare script: is the dashboard right?

    uv run python -m compare --sqlite data/m1/dashboard.db           the three counts
    uv run python -m compare --sqlite data/m1/dashboard.db --rows 20  and more of the rows that differ
    uv run python -m compare --postgres m2                           milestone 2 on: a schema in Postgres

It exits with code 0 when the dashboard equals the answer key, and with 1 when it does not.
"""

import argparse
import sys

from compare import tables
from compare.compare import compare, report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="compare", description=__doc__.splitlines()[0])
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--sqlite", help="the SQLite file that holds the dashboard's tables")
    where.add_argument("--postgres", help="the schema in Postgres that holds them, such as m2")
    parser.add_argument("--dsn", default="postgresql://marigold:marigold@localhost:5460/marigold")
    parser.add_argument("--rows", type=int, default=6, help="how many differing rows to print")
    args = parser.parse_args(argv)
    made = tables.read_sqlite(args.sqlite) if args.sqlite else tables.read_postgres(args.dsn, args.postgres)
    result = compare(made)
    print(report(result, args.rows))
    return 0 if result["equal"] else 1


if __name__ == "__main__":
    sys.exit(main())
