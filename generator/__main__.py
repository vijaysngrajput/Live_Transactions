"""The transaction generator, from a terminal.

    uv run python -m generator describe              the stream in numbers
    uv run python -m generator show --minute 12:08   the messages sent in one minute
    uv run python -m generator show --wallet W031    the messages of one wallet
    uv run python -m generator play --speed 60       print the stream as it is sent, 60 times faster
    uv run python -m generator key                   write the answer key files
    uv run python -m generator key --check           fail if they are out of date
"""

import argparse
import sys
from collections import Counter

from generator import cases, key_files, play
from generator.catalog import STREAM_END, STREAM_START, minute_text, money
from generator.generate import messages, transactions


def _describe() -> None:
    all_of_them = transactions()
    kinds = Counter(t.kind for t in all_of_them)
    late = cases.late_payments()
    print("Marigold Pay, Friday 27 November 2026, 11:30 to 13:00")
    print(f"  transactions   {len(all_of_them):>5}   on {len({t.wallet_id for t in all_of_them})} wallets")
    print(f"  top-ups        {kinds['top_up']:>5}")
    print(f"  payments       {kinds['payment']:>5}   {money(sum(t.amount_cents for t in all_of_them if t.kind == 'payment'))}")
    print(f"  refunds        {kinds['refund']:>5}")
    print(f"  sent late      {len(late):>5}   payments that reach us in another minute than their own")
    print("The same seed gives the same stream, every time.")


def _show(minute: str | None, wallet: str | None) -> None:
    for t in messages():
        if minute and minute_text(t.sent_time)[-5:] != minute:
            continue
        if wallet and t.wallet_id != wallet:
            continue
        print(t.line())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="generator", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("describe")
    show = commands.add_parser("show")
    show.add_argument("--minute")
    show.add_argument("--wallet")
    player = commands.add_parser("play")
    player.add_argument("--speed", type=float, default=60.0)
    key = commands.add_parser("key")
    key.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)

    if args.command == "describe":
        _describe()
    elif args.command == "show":
        _show(args.minute, args.wallet)
    elif args.command == "play":
        minutes = (STREAM_END - STREAM_START).total_seconds() / 60 / args.speed
        print(f"# The stream, {args.speed:g} times faster. About {minutes:.1f} minutes. Stop with Ctrl+C.", file=sys.stderr)
        try:
            for t in play.at_speed(args.speed):
                print(t.line(), flush=True)
        except KeyboardInterrupt:
            pass
    elif args.command == "key":
        if args.check:
            if not key_files.up_to_date():
                print("The answer key files are out of date. Run: uv run python -m generator key")
                return 1
            print("The answer key files are up to date.")
        else:
            key_files.write()
            print(f"Wrote {key_files.ANSWER_KEY.name} and {key_files.PLANTED_CASES.name} in answer_key/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
