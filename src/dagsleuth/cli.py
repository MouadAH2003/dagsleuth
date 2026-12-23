"""Command line: ``dagsleuth excerpt task.log``."""

from __future__ import annotations

import argparse
import json
import sys

from dagsleuth import __version__
from dagsleuth.excerpt import extract


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dagsleuth", description="Find the failing part of an Airflow task log.")
    parser.add_argument("--version", action="version", version=f"dagsleuth {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    ex = sub.add_parser("excerpt", help="print the part of a task log that explains the failure")
    ex.add_argument("log", help="path to a task log, or - to read standard input")
    ex.add_argument("--context", type=int, default=5, help="lines kept on each side of the first error (default 5)")
    ex.add_argument("--tail", type=int, default=50, help="last lines of the log to keep (default 50)")
    ex.add_argument("--json", action="store_true", help="print the excerpt as JSON")

    args = parser.parse_args(argv)
    if args.log == "-":
        text = sys.stdin.read()
    else:
        with open(args.log, encoding="utf-8", errors="replace") as handle:
            text = handle.read()

    result = extract(text, context=args.context, tail=args.tail)
    print(json.dumps(result.to_dict(), indent=2) if args.json else result.render())
    return 0 if result.found else 1


if __name__ == "__main__":
    raise SystemExit(main())
