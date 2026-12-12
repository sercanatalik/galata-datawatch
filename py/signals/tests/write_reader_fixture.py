"""Write what galata-research reads from the Rust readers' fixture tape.

    cd py/signals && uv run python tests/write_reader_fixture.py

Not a test: pytest imports it and finds nothing to run. It reads
`crates/galata-signals/tests/fixture/tape`, which `tests/fixture.rs` writes,
through the readers `py/signals` uses (`gr.market.trades`, `quotes`,
`gr.clocks.funding`, `funding_live`, `marks`), and writes each read as an
Arrow IPC file under `tests/fixture/expected/`. `tests/readers.rs` holds the
Rust readers to those files with no tolerance.

Run it only when the fixture changes, or when the galata-research pin moves:
the commit that wrote the files is recorded beside them, in `expected/CODE`.

With `--var <scratch root> --out <dir> --day <YYYY-MM-DD>` it makes the same
reads over one whole day of a copy of the recorded tape, for
`tests/recorded.rs`.

Times are written as int64 microseconds and strings as `string`, so the Rust
test reads plain columns.
"""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

FIXTURE = Path(__file__).resolve().parents[3] / "crates" / "galata-signals" / "tests" / "fixture"
D1 = datetime(2026, 1, 5, tzinfo=UTC)
D3 = D1 + timedelta(days=2)


def plain(frame):
    """A polars frame as an Arrow table of int64, float64 and string columns."""
    import polars as pl
    import pyarrow as pa

    frame = frame.with_columns(pl.col(pl.Datetime).dt.epoch("us"))
    table = frame.to_arrow()
    fields = [pa.field(f.name, pa.string() if pa.types.is_large_string(f.type) else f.type) for f in table.schema]
    return table.cast(pa.schema(fields))


def write(frame, name: str, out: Path) -> None:
    import pyarrow as pa
    import pyarrow.ipc as ipc

    table = plain(frame)
    path = out / f"{name}.arrow"
    path.parent.mkdir(parents=True, exist_ok=True)
    with pa.OSFile(str(path), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    print(f"{name}: {table.num_rows} rows")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--var", type=Path, help="a scratch root to read in place of the fixture")
    parser.add_argument("--out", type=Path, help="where to write, with --var")
    parser.add_argument("--day", help="the UTC day to read, YYYY-MM-DD, with --var")
    parser.add_argument("--trades-day", help="the UTC day of trades to read, when it is another")
    args = parser.parse_args(argv)
    if args.var is not None:
        return recorded(args)
    if not (FIXTURE / "tape").is_dir():
        print(f"no fixture tape at {FIXTURE / 'tape'}: write it with tests/fixture.rs first", file=sys.stderr)
        return 1
    # galata-research reads the record from GALATA_VAR; set before it loads.
    os.environ["GALATA_VAR"] = str(FIXTURE)
    import galata_research as gr

    out = FIXTURE / "expected"
    write(gr.market.trades(None, D1, D3).collect(), "trades", out)
    write(gr.market.trades(["BTC"], D1 + timedelta(hours=10), D1 + timedelta(hours=11)).collect(), "trades_btc_hour", out)
    reads(gr, D1, D3, out)
    (out / "CODE").write_text(f"galata-research {commit()}\n")
    print(f"galata-research {commit()}")
    return 0


def reads(gr, lo: datetime, hi: datetime, out: Path) -> None:
    """Every read but trades over `[lo, hi)`."""
    write(gr.market.quotes(None, lo, hi).collect(), "quotes", out)
    write(gr.clocks.funding(None, lo, hi).collect(), "funding", out)
    write(gr.clocks.funding_live(None, lo, hi).collect(), "funding_live", out)
    write(gr.clocks.funding_live(None, lo, hi, collapse=True).collect(), "funding_live_collapsed", out)
    write(gr.clocks.marks(None, lo, hi).collect(), "marks", out)
    write(gr.clocks.marks(None, lo, hi, collapse=True).collect(), "marks_collapsed", out)


def recorded(args) -> int:
    """The same reads over one whole day of a scratch root: what `tests/recorded.rs` is held to."""
    if not (args.var / "SCRATCH").is_file():
        print(f"{args.var} is not a scratch root: make one with scripts/make-scratch-root.sh", file=sys.stderr)
        return 1
    if args.out is None or args.day is None:
        print("--var needs --out and --day", file=sys.stderr)
        return 1
    os.environ["GALATA_VAR"] = str(args.var.resolve())
    import galata_research as gr

    lo = datetime.fromisoformat(args.day).replace(tzinfo=UTC)
    trades = datetime.fromisoformat(args.trades_day or args.day).replace(tzinfo=UTC)
    write(gr.market.trades(None, trades, trades + timedelta(days=1)).collect(), "trades", args.out)
    reads(gr, lo, lo + timedelta(days=1), args.out)
    # The days read, for the Rust test to read the same ones.
    (args.out / "DAYS").write_text(f"day {lo.date()}\ntrades {trades.date()}\n")
    print(f"galata-research {commit()}")
    return 0


def commit() -> str:
    record = json.loads(importlib.metadata.distribution("galata-research").read_text("direct_url.json") or "{}")
    return record.get("vcs_info", {}).get("commit_id", "unpinned")


if __name__ == "__main__":
    raise SystemExit(main())
