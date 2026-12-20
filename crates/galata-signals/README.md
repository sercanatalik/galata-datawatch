# galata-signals

The market-data signals computed in Rust: galata-quant's arithmetic over the
tape, written through the signals schema. The lane runs one binary,
`galata-quant-signals`; this crate also holds two development tools that are
in no image.

## History from the archive: `galata-signals-history`

A signal's rows recomputed as of every past day, from the crypto archive's
Hyperliquid 1m bars, by the calculator the lane runs
(`add-signal-history-from-archive`). The files it writes are the signal files
`algo-backtest slice --signals` carries, so a backtest over 2025 is handed the
forecasts a live reader would have held.

Built only with `--features history`: the flows image builds
`-p galata-signals` without it, so none of this is compiled there. Its archive
reader is the binary's own; the library the lane runs never reads the archive.

```text
  archive (read only)            scratch root                     history folder
  crypto/candles_1m       -->    SCRATCH, inputs.json      -->    run.json
  crypto/gaps                    tape/kind=candles 1m, 1h         days/<day>.jsonl
  crypto/_catalog/coverage                                        realvol.jsonl
                                                                  inputs.json
          layout                          realvol                 compare.json
```

### 1. Lay the archive out as a tape

```sh
cargo build --release -p galata-signals --features history --bin galata-signals-history
galata-signals-history layout --archive <local copy of the archive> --scratch <new folder> \
    [--instruments BTC,ETH] [--from 2025-03-22] [--to 2026-12-08]
```

- Reads a local copy of the archive, never the share from inside a container.
  Each month's file is taken by its name (`data.parquet`), so a `._` file the
  share leaves beside it is never opened. Nothing under the archive is written,
  and a layout under it is refused.
- Without `--instruments`, every instrument the coverage catalog holds
  Hyperliquid bars of. One the archive does not hold is refused by name.
- Every 1m bar is laid out received at its close, with its trade count, so the
  tape's reader takes it as closed. A bar a stated gap reaches is left out.
- An **hourly bar** is built from the 1m bars of its hour: open at the first,
  close at the last, high and low over them. The archive holds a 1m bar only for
  a minute with a trade, as Hyperliquid's own hourly candle is built from the
  hour's trades, so a quiet minute does not stop its hour; a gap leaves out only
  the minutes it reaches. An hour with no bar left has none.
- The root is built under a temporary name beside it and renamed into place,
  marker and `inputs.json` last: a layout that stops leaves no root. A root is
  laid out once; an existing folder is refused.
- `inputs.json`: the archive files read with their size and SHA-256 (digested
  before and after the read; a file that changed meanwhile refuses the layout),
  each instrument's `partial` days, the gaps stated over the span, and each
  instrument's bars laid out.

### 2. Compute the history

```sh
nice -n 10 galata-signals-history realvol --scratch <scratch root> --out <folder> \
    [--from <day>] [--to <day>] [--workers 4]
```

The scratch root's hourly bars are read once, and the calculator's own
`realvol::rows` is called for each UTC day's close, `--workers` days at once.
The driver names the period; the calculator reads no bar closing after it. A
row the calculator refuses is written absent with its reason, as live: an
instrument's first 190 whole days (`N whole days, under 190: ...`), and a day
the tape does not hold whole.

**The computed instant of each row** is the lane's schedule, one table in the
driver (`drive::SCHEDULES`), so a backtest hands a row only when a live reader
would have held it:

| Signal | As of | Computed |
|---|---|---|
| `realvol` | each UTC day's close | 00:15 UTC after it |

Any other signal is refused by name: its calculator does not name a past
period in process.

| File | What it holds |
|---|---|
| `run.json` | the run's identity: signal, first day, code, the archive files the root was laid out from. Written first |
| `days/<day>.jsonl` | the day's rows, one `SignalRow` per line; complete once renamed into place |
| `realvol.jsonl` | every day's rows in computed order: **the file a slice carries** |
| `inputs.json` | signal, schedule, code, archive files and digests, instruments, span, rows, rows with a value, rows absent by reason and instrument, each instrument's first day with a value, partial days, gaps, the file's SHA-256 |

- **Stopped, it continues.** Run again into the same folder, every complete day
  is kept as written and the rest computed. A changed scratch root (other
  archive files), a changed first day, another signal or another build of the
  calculator is refused: use another folder.
- **The same run writes the same bytes**, whatever `--workers`.
- The root must carry the `SCRATCH` marker and an `inputs.json` the layout
  wrote; the record has neither and is refused. An output folder under the
  scratch root's tape, or under any folder holding a tape and no marker, is
  refused.

### 3. Compare with the live rows

```sh
scripts/make-scratch-root.sh <live copy> --record <record> --from <day> --to <day> --kinds signals
galata-signals-history compare --history <folder> --live <live copy> --tolerance 1e-9
```

Over the days both sides hold, per measure and instrument: the rows both hold,
those agreeing within the relative tolerance (or both absent), those with a
value on one side only, the largest difference and its day, and the rows one
side alone holds. A live value against a history row absent because an archive
gap reaches its day is listed as the live side's alone, with the gap. The report
is printed and written to `<folder>/compare.json`. Archive bars and tape bars
come from two feeds of one venue, so the report is the result, not a pass or a
fail.

## Measured

From a local copy of the archive's Hyperliquid bars: 22 instruments,
2025-03-22 to 2026-12-08, 25 archive files (371 MB). Measured on Linux in the
Rust image (`rust:1.98.1-bookworm`, 4 CPUs, 6 GB), each three times, peak memory
as the process's `VmHWM`, under `nice`:

| Step | Wall time | Peak memory | Result |
|---|---|---|---|
| `layout` | 18.8 to 20.0 s | 185 to 194 MiB | 11,254,269 1m bars and 207,526 hourly bars; 357 MB, 1,256 files |
| `realvol`, 4 workers | 6.5 to 6.7 s | 58 to 59 MiB | 627 days, 60,774 rows, 31,115 with a value |

On the development Mac (release build) the same steps took 27 s and 4.5 s.

- **The bars are the archive's.** For every instrument the 1m bars laid out
  equal the archive's outside its stated gaps (there are none inside one), and
  the hourly bars equal the hours holding a 1m bar outside them.
- **First forecasts.** BTC, ETH, HYPE, NEAR and SOL from 2025-09-28, 190 whole
  days after the archive's first; each later listing 190 whole days after its
  own. 28,077 rows are absent for too few days and 1,582 for a day not whole;
  per instrument, in days (each day is seven rows):

  | Instrument | Too few whole days | Day not whole | First value |
  |---|---|---|---|
  | BTC, ETH, HYPE, NEAR, SOL | 189 | 2 | 2025-09-28 |
  | ZEC | 189 | 2 | 2026-04-10 |
  | XYZ100 | 189 | 2 | 2026-04-21 |
  | NVDA | 189 | 2 | 2026-05-21 |
  | GOOGL | 189 | 5 | 2026-05-30 |
  | AAPL | 189 | 19 | 2026-06-16 |
  | GOLD, LIT | 189 | 2 | 2026-06-30 |
  | SILVER | 189 | 2 | 2026-07-04 |
  | AMD | 189 | 45 | 2026-07-25 |
  | CL | 189 | 13 | 2026-07-26 |
  | MU | 189 | 34 | 2026-07-29 |
  | BRENTOIL | 189 | 2 | 2026-09-10 |
  | BABA | 189 | 59 | 2026-09-15 |
  | SKHX | 189 | 21 | 2026-09-16 |
  | SP500 | 189 | 2 | 2026-09-24 |
  | SPCX | 189 | 2 | 2026-11-23 |
  | ANT | 42 | 2 | none: 44 days held |

- **The same bytes on one platform.** Three runs on Linux wrote the same file,
  as runs on macOS do. Across the two, 559 of the 60,774 rows differ in their
  value's last bit (at most 6.4e-16 relative), every other field equal: the two
  platforms' math libraries round `ln` and `sqrt` differently.
- **The hourly rule.** With an hour kept only when all 60 of its minutes traded,
  BTC held 536 whole days of 627 and NVDA 69 of 392, so most instruments never
  reached 190. With a stated gap dropping its whole hour, the archive's 269
  silences (median 70 s) cost about 1,355 instrument-days of forecasts. Both were
  replaced by the rule above on 2026-12-20.

**Against the live rows** (`--tolerance 1e-9`, relative), over the nine days the
development record and the history both hold, 2026-11-30 to 2026-12-08, 19
instruments:

| Measure | Rows both hold | Agree | Largest difference |
|---|---|---|---|
| `rv_sigma_1d` | 136 | 129 | 3.1e-3 (GOLD, 2026-12-04) |
| `sigma_1d`, `sigma_7d`, `vol_term`, `qlike_*` | 136 each | 8 each (ANT) | 0.13 to 0.63 |

- `rv_sigma_1d`, the day's own realized volatility, agrees to about 1e-16 on
  every day whose hourly bars the two feeds hold alike. Over 2026-04-22 to
  2026-12-08 the hourly closes the two hold agree on more than 99.9% of hours
  (BTC 5,528 of 5,530); the rest differ by a tick at the hour's edge.
- The fitted measures differ because their inputs do, not their arithmetic:
  this crate's calculator over a copy of the live tape gives the live rows to
  about 1e-13. Live fits on the days its own tape holds (about 230), the history
  on every whole day since 2025; and the archive lacks the hour from 08:00 on
  2026-11-28 for every instrument (a stated `archive-missing` gap), so that day
  is not whole and every later fit stands on a different run of days.
- LIT, NEAR and ZEC are in the archive and not in the development record's
  signals; the record's rates and FX instruments are not in the archive.

Read a backtest's result as a ranking of settings under these forecasts, not
as the live forecasts replayed.
