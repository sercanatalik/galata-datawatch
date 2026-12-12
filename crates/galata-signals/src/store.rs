//! **The tape as the cursor, and one run as one commit.**
//!
//! [`stored_asof`] is the newest `asof` per horizon already on the tape for
//! `varcov`. [`commit`] writes a run through `signals::write`, and refuses a
//! run the tape already holds: on 2026-11-18 one run's hand-off was committed
//! three times by consecutive processes, three identical segments under one
//! `computed_micros`, and the tape's judge reported the overlaps hourly
//! (`design/measured.md`). Taken under the tape's exclusive hold, the cursor is
//! read again there, so of two runs at once at most one writes a horizon.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Duration;

use arrow::array::{Array, Int64Array, StringArray};
use galata_datawatch::signals;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::VARCOV;
use crate::rows::{Row, batch};

/// How long a commit waits out a writer holding the tape: a projection has
/// taken 25 minutes under load (`py/signals/frontier.py`).
pub const PATIENCE: Duration = Duration::from_secs(50 * 60);

fn segments(tape_root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(dates) = std::fs::read_dir(tape_root.join("kind=signals")) else {
        return out;
    };
    for date in dates.flatten() {
        if let Ok(files) = std::fs::read_dir(date.path()) {
            for f in files.flatten() {
                let p = f.path();
                if p.extension().is_some_and(|e| e == "parquet") {
                    out.push(p);
                }
            }
        }
    }
    out.sort();
    out
}

/// The newest `asof` per horizon stored for `varcov`.
pub fn stored_asof(tape_root: &Path) -> Result<BTreeMap<String, i64>, String> {
    let mut out: BTreeMap<String, i64> = BTreeMap::new();
    for path in segments(tape_root) {
        let file = File::open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let names = ["signal", "horizon", "asof_micros"];
        let schema = builder.parquet_schema();
        let indices: Vec<usize> = names
            .iter()
            .map(|n| {
                (0..schema.num_columns())
                    .find(|k| schema.column(*k).name() == *n)
                    .ok_or_else(|| format!("{}: no {n}", path.display()))
            })
            .collect::<Result<_, _>>()?;
        let mask = ProjectionMask::leaves(schema, indices);
        let reader = builder
            .with_projection(mask)
            .build()
            .map_err(|e| format!("{}: {e}", path.display()))?;
        for b in reader {
            let b = b.map_err(|e| format!("{}: {e}", path.display()))?;
            let signal = b
                .column_by_name("signal")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>());
            let horizon = b
                .column_by_name("horizon")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>());
            let asof = b
                .column_by_name("asof_micros")
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
            let (Some(signal), Some(horizon), Some(asof)) = (signal, horizon, asof) else {
                return Err(format!("{}: not the signals schema", path.display()));
            };
            for i in 0..b.num_rows() {
                if signal.value(i) == VARCOV && !asof.is_null(i) {
                    let e = out.entry(horizon.value(i).to_string()).or_insert(i64::MIN);
                    *e = (*e).max(asof.value(i));
                }
            }
        }
    }
    Ok(out)
}

/// The rows of one signal whose asof lies in `[lo, hi)`, in file then row
/// order, every field of the schema.
///
/// The dataset is partitioned by asof date and only ever grows: one file per
/// commit, a dozen calculators, every half hour. A span names the dates it
/// can be in, so only those directories are listed
/// (`py/signals/frontier.py`'s `signal_files`). A file still being written,
/// its name starting with a dot, is not read.
pub fn signal_rows(tape_root: &Path, signal: &str, lo: i64, hi: i64) -> Result<Vec<Row>, String> {
    const DAY: i64 = 86_400_000_000;
    let mut out = Vec::new();
    if hi <= lo {
        return Ok(out);
    }
    let (first, last) = (lo.div_euclid(DAY), (hi - 1).div_euclid(DAY));
    for dir in crate::frontier::dates(&tape_root.join("kind=signals")) {
        let name = dir
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        let day = name
            .strip_prefix("date=")
            .and_then(|d| d.parse::<jiff::civil::Date>().ok())
            .and_then(|d| d.to_zoned(jiff::tz::TimeZone::UTC).ok())
            .map(|z| z.timestamp().as_microsecond().div_euclid(DAY));
        if !day.is_some_and(|d| first <= d && d <= last) {
            continue;
        }
        for path in crate::frontier::committed(&dir) {
            let at = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
            let file = File::open(&path).map_err(|e| at(&e))?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| at(&e))?
                .build()
                .map_err(|e| at(&e))?;
            for batch in reader {
                let batch = batch.map_err(|e| at(&e))?;
                out.extend(
                    crate::rows::from_batch(&batch)
                        .map_err(|e| at(&e))?
                        .into_iter()
                        .filter(|r| {
                            r.signal == signal && r.asof_micros >= lo && r.asof_micros < hi
                        }),
                );
            }
        }
    }
    Ok(out)
}

/// What a commit did.
#[derive(Debug, Clone, PartialEq)]
pub enum Committed {
    /// Rows written, in these segments.
    Written { rows: usize, segments: Vec<PathBuf> },
    /// Nothing: every horizon was stored by another run meanwhile.
    Nothing,
}

/// Write one run's rows, under the tape's exclusive hold. Refused when a
/// segment of this `computed_micros` is already on the tape; rows of a horizon
/// another run stored meanwhile are dropped.
pub fn commit(
    tape_root: &Path,
    rows: Vec<Row>,
    computed_micros: i64,
    run_id: &str,
    code: &str,
    patience: Duration,
) -> Result<Committed, String> {
    let _hold = galata_segments::wait(tape_root, galata_segments::Mode::Exclusive, patience)
        .map_err(|e| format!("the tape is held: {e}"))?;
    let prefix = format!("t-{computed_micros}_");
    if let Some(found) = segments(tape_root).into_iter().find(|p| {
        p.file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with(&prefix))
    }) {
        return Err(format!(
            "run {run_id} is already on the tape ({}): one run is one commit",
            found.display()
        ));
    }
    let stored = stored_asof(tape_root)?;
    let rows: Vec<Row> = rows
        .into_iter()
        .filter(|r| stored.get(&r.horizon).is_none_or(|s| r.asof_micros > *s))
        .collect();
    if rows.is_empty() {
        return Ok(Committed::Nothing);
    }
    let n = rows.len();
    let segments = signals::write(tape_root, computed_micros, run_id, code, &batch(&rows)?)
        .map_err(|e| e.to_string())?;
    Ok(Committed::Written { rows: n, segments })
}

/// The columns of a signals segment that say which rows it holds, read
/// without the rest.
fn scan<F: FnMut(&str, &str, &str, &str, i64, Option<f64>, i64)>(
    path: &Path,
    mut each: F,
) -> Result<(), String> {
    let at = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    let file = File::open(path).map_err(|e| at(&e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| at(&e))?;
    let names = [
        "signal",
        "horizon",
        "measure",
        "ticker_i",
        "asof_micros",
        "value",
        "computed_micros",
    ];
    let schema = builder.parquet_schema();
    let indices: Vec<usize> = names
        .iter()
        .map(|n| {
            (0..schema.num_columns())
                .find(|k| schema.column(*k).name() == *n)
                .ok_or_else(|| at(&format!("no {n}")))
        })
        .collect::<Result<_, _>>()?;
    let mask = ProjectionMask::leaves(schema, indices);
    for batch in builder.with_projection(mask).build().map_err(|e| at(&e))? {
        let batch = batch.map_err(|e| at(&e))?;
        let text = |name: &str| {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| at(&format!("{name} is not a string")))
        };
        let int = |name: &str| {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| at(&format!("{name} is not an int64")))
        };
        let (signal, horizon, measure, ticker) = (
            text("signal")?,
            text("horizon")?,
            text("measure")?,
            text("ticker_i")?,
        );
        let (asof, computed) = (int("asof_micros")?, int("computed_micros")?);
        let value = batch
            .column_by_name("value")
            .and_then(|c| c.as_any().downcast_ref::<arrow::array::Float64Array>())
            .ok_or_else(|| at(&"value is not a float64"))?;
        for i in 0..batch.num_rows() {
            each(
                signal.value(i),
                horizon.value(i),
                measure.value(i),
                ticker.value(i),
                asof.value(i),
                (!value.is_null(i)).then(|| value.value(i)),
                computed.value(i),
            );
        }
    }
    Ok(())
}

/// The newest `asof` stored for one signal's horizon: the tape is the cursor.
///
/// The dataset is filed by asof date, so the newest asof is in the latest
/// date that holds the signal at all: the dates are read newest first and the
/// read stops at the first that does. `py/signals` opens every footer the
/// dataset ever wrote for the same answer.
pub fn newest_asof(tape_root: &Path, signal: &str, horizon: &str) -> Result<Option<i64>, String> {
    for dir in crate::frontier::dates(&tape_root.join("kind=signals"))
        .into_iter()
        .rev()
    {
        let mut newest: Option<i64> = None;
        for path in crate::frontier::committed(&dir) {
            scan(&path, |s, h, _, _, asof, _, _| {
                if s == signal && h == horizon {
                    newest = newest.max(Some(asof));
                }
            })?;
        }
        if newest.is_some() {
            return Ok(newest);
        }
    }
    Ok(None)
}

/// One stored figure: the newest computation of a measure for an instrument
/// at an asof.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    /// The instrument.
    pub ticker: String,
    /// The measure.
    pub measure: String,
    /// The period's end.
    pub asof: i64,
    /// The figure, absent when the row was.
    pub value: Option<f64>,
}

/// A signal's own stored history: for each instrument, measure and asof in
/// `[lo, hi)`, **the newest computation**, whichever writer wrote it. A redo
/// adds a row beside the one it repairs (the dataset is additive-only), and
/// both in a baseline would keep the wrong figure in the median it was redone
/// to replace.
pub fn history(
    tape_root: &Path,
    signal: &str,
    measures: &[&str],
    lo: i64,
    hi: i64,
) -> Result<Vec<Stored>, String> {
    const DAY: i64 = 86_400_000_000;
    let mut newest: BTreeMap<(String, String, i64), (i64, Option<f64>)> = BTreeMap::new();
    if hi <= lo {
        return Ok(Vec::new());
    }
    let (first, last) = (lo.div_euclid(DAY), (hi - 1).div_euclid(DAY));
    for dir in crate::frontier::dates(&tape_root.join("kind=signals")) {
        let day = dir
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("date="))
            .and_then(|d| d.parse::<jiff::civil::Date>().ok())
            .and_then(|d| d.to_zoned(jiff::tz::TimeZone::UTC).ok())
            .map(|z| z.timestamp().as_microsecond().div_euclid(DAY));
        if !day.is_some_and(|d| first <= d && d <= last) {
            continue;
        }
        for path in crate::frontier::committed(&dir) {
            scan(&path, |s, _, measure, ticker, asof, value, computed| {
                if s != signal || !measures.contains(&measure) || asof < lo || asof >= hi {
                    return;
                }
                let held = newest
                    .entry((ticker.to_string(), measure.to_string(), asof))
                    .or_insert((computed, value));
                // The later computation; of two at one instant, the later read.
                if computed >= held.0 {
                    *held = (computed, value);
                }
            })?;
        }
    }
    Ok(newest
        .into_iter()
        .map(|((ticker, measure, asof), (_, value))| Stored {
            ticker,
            measure,
            asof,
            value,
        })
        .collect())
}

/// Which run a commit is of.
#[derive(Debug, Clone, Copy)]
pub struct Commit<'a> {
    /// The signal.
    pub signal: &'a str,
    /// Its horizon.
    pub horizon: &'a str,
    /// The run's clock reading.
    pub computed_micros: i64,
    /// The run's name.
    pub run_id: &'a str,
    /// Which code computed it.
    pub code: &'a str,
    /// Whether the rows repair a stored period.
    pub redo: bool,
}

/// Write one run of a period calculator, under the tape's exclusive hold.
///
/// Refused when this run is already on the tape: a segment of this
/// `computed_micros` holding the signal's rows. Without `redo`, the cursor is
/// read again under the hold and rows at or before it are dropped, so of two
/// runs at once at most one writes a period. With `redo` the rows are
/// appended beside what is stored.
pub fn commit_period(
    tape_root: &Path,
    commit: &Commit<'_>,
    rows: Vec<Row>,
    patience: Duration,
) -> Result<Committed, String> {
    let Commit {
        signal,
        horizon,
        computed_micros,
        run_id,
        code,
        redo,
    } = *commit;
    let _hold = galata_segments::wait(tape_root, galata_segments::Mode::Exclusive, patience)
        .map_err(|e| format!("the tape is held: {e}"))?;
    let prefix = format!("t-{computed_micros}_");
    for path in segments(tape_root) {
        if !path
            .file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with(&prefix))
        {
            continue;
        }
        let mut ours = false;
        scan(&path, |s, _, _, _, _, _, _| ours |= s == signal)?;
        if ours {
            return Err(format!(
                "run {run_id} is already on the tape ({}): one run is one commit",
                path.display()
            ));
        }
    }
    let stored = if redo {
        None
    } else {
        newest_asof(tape_root, signal, horizon)?
    };
    let rows: Vec<Row> = rows
        .into_iter()
        .filter(|r| stored.is_none_or(|s| r.asof_micros > s))
        .collect();
    if rows.is_empty() {
        return Ok(Committed::Nothing);
    }
    let n = rows.len();
    let segments = signals::write(tape_root, computed_micros, run_id, code, &batch(&rows)?)
        .map_err(|e| e.to_string())?;
    Ok(Committed::Written { rows: n, segments })
}
