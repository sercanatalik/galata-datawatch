# The readers' fixture

A small synthetic tape, and what galata-research reads from it. `tests/readers.rs`
holds each Rust reader to the second with no tolerance: every double is
compared by its bits.

```
  tape/        written by tests/fixture.rs        (cargo test -p galata-signals --test fixture -- --ignored)
  old-marks/   a tape whose marks predate `mid`   (the same run)
  expected/    what galata-research reads         (cd py/signals && uv run python tests/write_reader_fixture.py)
```

Run both, in that order, when a case is added or when the galata-research pin
in `py/signals/pyproject.toml` moves. `expected/CODE` names the commit that
wrote `expected/`: galata-research 187c56b, the pin, on 2026-12-12.

Everything here is made up: one venue, three instruments (BTC, ETH, CL), two
days (2026-01-05 and 2026-01-06). No row is a real price.

## The cases

Each row is there for one rule. `seq` is the row's `stream_seq`; times are on
2026-01-05 unless a day is given.

| Rule | Where | Rows |
|---|---|---|
| A replayed execution is counted once | `kind=trades`, day one, both segments | trade `a1`: seq 100 received 10:00:01, seq 200 received 10:00:41 |
| Trades of one message sharing a time keep their order | `kind=trades`, day one, first segment | seq 100, three trades at 10:00:00.001, ids `a3`, `a1`, `a2` |
| A row at the window's end is left out | `kind=trades`, day one | `b9` at 10:59:59.999, `b10` at 11:00:00.000 |
| Trades with no id are one execution per instrument | `kind=trades`, 2026-01-06 | CL, seq 301 and 302, `trade_id` null |
| Two quotes in one millisecond are both kept | `kind=quotes`, day one | BTC, seq 400, at 10:00:00.005, bids 100 and 100.5 |
| A spread the venue does not state is absent | `kind=quotes`, every row | `bid_spread`, `ask_spread` null |
| A settlement fetched twice is counted once | `kind=funding`, day one, both segments | BTC 08:00: seq 500 received 08:00:01, seq 520 received 09:00:00 |
| A live prediction is not a settlement | `kind=funding`, both days | untimed rows seq 501 to 506 and 541; timed rows seq 500, 520, 540 |
| The same rate pushed three times collapses | `kind=funding`, day one | BTC seq 501, 502, 503 at 0.00001; 504 at 0.00002; 505 at 0.00001 again |
| A tape without the premium still gives its rates | `kind=funding`, day one | both segments have no `premium` column; 2026-01-06's has it (seq 540) |
| A repeated mark collapses, a mark that returns is kept | `kind=marks`, day one | BTC seq 600, 601 at 10; 602 at 11; 603 at 10 |
| A venue that prints no index has none | `kind=marks`, every row | `index` null |
| A marks segment without `mid` is refused | `old-marks/tape/kind=marks` | its one segment has no `mid` column |
| A file still being written is not read | `kind=signals/date=2026-01-05` | `.writing.parquet`, a copy of one segment |
| Another signal's rows are left out | `kind=signals/date=2026-01-05` | `carry`: three rows (asofs 09:00, 09:00, 10:00); `basis`: one (09:00) |

## The decimals

The conversion is the stored integer as a double, over 10^18, which is
polars' cast and not always the nearest double.

| Stored | Where | Why |
|---|---|---|
| 0.1 | trade `a3`, price | no exact double; here the conversion is the nearest |
| 98765.432109876543210987 | trade `a2`, price | 18 places |
| 123456789.123456789123456789 | trade `a2`, size | 27 digits: the stored integer does not fit a double exactly |
| 0.000012500000000001 | ETH settlement, rate | 18 places, in a rate |
