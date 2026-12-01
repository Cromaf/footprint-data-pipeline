"""Command line: python -m gfn_pipeline

all [--years 2010-2025]                                  all entities, all steps
<entity> [--run-id X] [--years ...]                      extract + transform + load
<entity> extract [--run-id X] [--years ...]              new run_id if not given
<entity> transform|load --run-id X                       run_id required
"""

from __future__ import annotations

import argparse
import re
import sys

from gfn_pipeline.config import configure_logging
from gfn_pipeline.pipeline import ENTITIES, STEP_FUNCTIONS, STEPS, new_run_id, run_all, run_entity


def parse_years(text: str) -> list[int]:
    """'2015' -> [2015]; '2010-2025' -> [2010, ..., 2025]."""
    try:
        if "-" in text:
            start, end = (int(part) for part in text.split("-", 1))
            if start > end:
                raise ValueError
            return list(range(start, end + 1))
        return [int(text)]
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected YYYY or YYYY-YYYY, got {text!r}") from exc


def parse_run_id(text: str) -> str:
    """Letters, digits, '-' and '_' only (like a Step Functions execution name):
    the run_id becomes part of storage paths."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", text):
        raise argparse.ArgumentTypeError(f"invalid run id {text!r}: use letters, digits, - or _")
    return text


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m gfn_pipeline",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("target", choices=["all", *ENTITIES], help="'all' or one entity")
    parser.add_argument("step", nargs="?", choices=STEPS, help="run only this step")
    parser.add_argument("--run-id", type=parse_run_id, help="required for transform and load")
    parser.add_argument("--years", type=parse_years, help="footprint only: YYYY or YYYY-YYYY")
    return parser


def validate(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    if args.target == "all" and args.step:
        parser.error("'all' runs every step; use '<entity> <step>' for a single step")
    if args.step in ("transform", "load") and not args.run_id:
        parser.error(f"{args.step} needs --run-id (the run whose output it reads)")
    if args.years and args.step in ("transform", "load"):
        parser.error("--years only applies to extract")
    if args.years and args.target != "all" and not ENTITIES[args.target].yearly:
        parser.error(f"--years is not valid for {args.target}")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    validate(parser, args)
    configure_logging()
    run_id = args.run_id or new_run_id()
    try:
        if args.target == "all":
            run_all(run_id, args.years)
        elif args.step is None:
            run_entity(args.target, run_id, args.years)
        elif args.step == "extract":
            STEP_FUNCTIONS["extract"](run_id, args.target, args.years)
        else:
            STEP_FUNCTIONS[args.step](run_id, args.target)
    except Exception as exc:
        print(f"FAILED run_id={run_id}: {exc}", file=sys.stderr)
        return 1
    print(f"OK run_id={run_id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
