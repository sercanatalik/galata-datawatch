"""`galata-signals varcov --var <root> --out <file.arrow> [--config signals.toml]`.

Exit codes, as the maintenance tools use them and the lane's runner reads them:

    0   wrote the rows to --out     1   broken
    2   bad argument                3   nothing new: no file written
"""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import sys
import tomllib
from datetime import datetime, timezone
from pathlib import Path

DONE, BROKEN, BAD_ARGUMENT, NOTHING = 0, 1, 2, 3
HERE = Path(__file__).resolve().parents[2]  # py/signals, beside signals.toml


def code() -> str:
    """galata-research's commit, from its install record (PEP 610), or `unpinned`."""
    try:
        record = json.loads(importlib.metadata.distribution("galata-research").read_text("direct_url.json") or "{}")
    except importlib.metadata.PackageNotFoundError:
        return "unpinned"
    return record.get("vcs_info", {}).get("commit_id", "unpinned")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="galata-signals")
    parser.add_argument("signal", choices=["varcov", "carry", "jumps", "jump_risk", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "backtest", "realvol", "macro"])
    parser.add_argument("--var", required=True, type=Path, help="the record's root, holding tape/")
    parser.add_argument("--out", required=True, type=Path, help="the Arrow IPC file to hand to galata-signals-commit")
    parser.add_argument("--config", type=Path, default=HERE / "signals.toml")
    parser.add_argument("--now", help="the run's computed instant, ISO 8601 with a zone (default: the clock)")
    parser.add_argument("--asof", help="a period end to compute, ISO 8601 with a zone (default: the latest whole one)")
    parser.add_argument("--redo", action="store_true", help="compute --asof though it is stored: the repair of a period stored short")
    try:
        args = parser.parse_args(argv)
    except SystemExit as exit_:
        return BAD_ARGUMENT if exit_.code else DONE
    tape = args.var / "tape"
    if not tape.is_dir():
        print(f"no tape at {tape}", file=sys.stderr)
        return BAD_ARGUMENT
    # galata-research reads the record from GALATA_VAR; set before it loads.
    os.environ["GALATA_VAR"] = str(args.var.resolve())
    from . import frontier, schema, varcov

    from . import activity, backtest, basis, carry, cascade, flow, jump_risk, jumps, leadlag, liquidity, macro, moments, realvol

    try:
        with args.config.open("rb") as fh:
            document = tomllib.load(fh)
        if args.signal in ("varcov", "backtest"):
            horizons = [varcov.Horizon.declared(name, table) for name, table in document.get("varcov", {}).items()]
            if not horizons:
                raise ValueError("declares no [varcov.*] horizon")
        elif args.signal in ("carry", "basis", "cascade", "moments"):
            declared = carry.Declared.declared(document.get("carry", {}))
        elif args.signal == "jump_risk":
            table = document.get("jump_risk", {}).get("1h")
            if table is None:
                raise ValueError("declares no [jump_risk.1h]")
            risk = jump_risk.Declared.declared(table)
        elif args.signal == "macro":
            table = document.get("macro", {}).get("3h")
            if table is None:
                raise ValueError("declares no [macro.3h]")
            classes = macro.Declared.declared(table)
    except (OSError, ValueError, TypeError, tomllib.TOMLDecodeError) as error:
        print(f"{args.config}: {error}", file=sys.stderr)
        return BAD_ARGUMENT
    now = datetime.fromisoformat(args.now) if args.now else datetime.now(timezone.utc)
    if now.tzinfo is None:
        print("--now needs a zone", file=sys.stderr)
        return BAD_ARGUMENT
    asof = datetime.fromisoformat(args.asof) if args.asof else None
    if asof is not None and asof.tzinfo is None:
        print("--asof needs a zone", file=sys.stderr)
        return BAD_ARGUMENT
    if args.redo and asof is None:
        print("--redo repairs one period: name it with --asof", file=sys.stderr)
        return BAD_ARGUMENT
    if asof is not None and args.signal in ("varcov", "jumps", "jump_risk"):
        print(f"{args.signal} follows its bars' closes and takes no --asof", file=sys.stderr)
        return BAD_ARGUMENT
    run = varcov.Run(computed_micros=varcov.micros(now), code=code(), signal=args.signal, asof=varcov.micros(asof) if asof else None, redo=args.redo)
    try:
        # Held shared, so a projection in progress is waited out (frontier.held).
        with frontier.held(tape):
            if args.signal == "varcov":
                varcov.compute(horizons, tape, run)
            elif args.signal == "carry":
                carry.compute(declared, tape, run)
            elif args.signal == "jumps":
                jumps.compute(tape, run)
            elif args.signal == "jump_risk":
                jump_risk.compute(risk, tape, run)
            elif args.signal == "basis":
                basis.compute(declared, tape, run)
            elif args.signal == "flow":
                flow.compute(tape, run)
            elif args.signal == "moments":
                moments.compute(tape, run, declared)
            elif args.signal == "cascade":
                cascade.compute(declared, tape, run)
            elif args.signal == "leadlag":
                leadlag.compute(tape, run)
            elif args.signal == "activity":
                activity.compute(tape, run)
            elif args.signal == "backtest":
                backtest.compute(horizons, tape, run)
            elif args.signal == "realvol":
                realvol.compute(tape, run)
            elif args.signal == "macro":
                macro.compute(classes, tape, run)
            else:
                liquidity.compute(tape, run)
    except frontier.NotWhole as error:
        print(f"bad argument: {error}", file=sys.stderr)
        return BAD_ARGUMENT
    except Exception as error:  # the tool's own failure, reported as broken
        print(f"broken: {type(error).__name__}: {error}", file=sys.stderr)
        return BROKEN
    for line in run.said:
        print(line)
    if not run.rows:
        return NOTHING
    schema.write(run.rows, args.out)
    print(f"{len(run.rows)} rows, run {run.run_id}, to {args.out}")
    return DONE


if __name__ == "__main__":
    sys.exit(main())
