//! **Recomputed rows against the live rows** (D5): over the days both hold,
//! per measure and instrument, the rows both hold, those agreeing within a
//! stated tolerance, the largest difference, and the rows one side alone
//! holds, with an archive gap named where one explains it.
//!
//! The live rows are read from a scratch copy of the tape's signals kind,
//! never the record: the root must carry the `SCRATCH` marker. Archive bars
//! and tape bars come from two feeds of the same venue, so the report is the
//! result, not a pass or a fail.

use std::collections::BTreeMap;
use std::path::Path;

use galata_signals::compare::relative;
use galata_signals::store;
use serde::Serialize;

use crate::archive::DAY;
use crate::drive::{self, Line};
use crate::layout::{GapOut, MARKER};

/// One measure of one instrument, compared.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Cell {
    /// Days both sides hold a row for.
    pub both: usize,
    /// Of those, both with values within the tolerance, or both absent.
    pub agree: usize,
    /// Of those, a value on one side and none on the other.
    pub value_on_one_side: usize,
    /// The largest relative difference between two values.
    pub largest: f64,
    /// The day it is on.
    pub largest_on: Option<String>,
    /// Days the recomputed side alone holds.
    pub history_only: Vec<String>,
    /// Days the live side alone holds, each with the gap that explains it, if any.
    pub live_only: Vec<(String, Option<String>)>,
}

/// **The report.**
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    pub signal: String,
    pub tolerance: f64,
    /// The days compared: from the later side's first to the earlier
    /// side's last; empty when the two do not overlap.
    pub first_day: Option<String>,
    pub last_day: Option<String>,
    pub days_compared: usize,
    /// Keyed by measure, then instrument.
    pub cells: BTreeMap<String, BTreeMap<String, Cell>>,
    /// Instruments with rows on one side only, whole.
    pub only_history_instruments: Vec<String>,
    pub only_live_instruments: Vec<String>,
}

/// The gap that reaches the day ending at `asof` for `ticker`, if any.
fn gap_for<'a>(gaps: &'a [GapOut], ticker: &str, asof: i64) -> Option<&'a GapOut> {
    gaps.iter().find(|g| {
        g.instrument.as_deref().is_none_or(|t| t == ticker)
            && g.from_micros < asof
            && g.to_micros > asof - DAY
    })
}

type Keyed = BTreeMap<(String, String, i64), (Option<f64>, Option<String>)>;

/// **Compare** a history folder against the live rows under `live`.
pub fn compare(history: &Path, live: &Path, tolerance: f64) -> Result<Report, String> {
    if !(tolerance.is_finite() && tolerance >= 0.0) {
        return Err(format!(
            "--tolerance {tolerance}: a relative difference of at least 0"
        ));
    }
    if !live.join(MARKER).is_file() {
        return Err(format!(
            "{} holds no {MARKER} marker: the live rows are read from a scratch copy \
             (scripts/make-scratch-root.sh --kinds signals), never the record",
            live.display()
        ));
    }
    let inputs: drive::Inputs = serde_json::from_str(
        &std::fs::read_to_string(history.join("inputs.json"))
            .map_err(|e| format!("{}: {e}", history.join("inputs.json").display()))?,
    )
    .map_err(|e| format!("{}: {e}", history.join("inputs.json").display()))?;
    let (first, last) = (
        crate::layout::parse_day(&inputs.first_day)?,
        crate::layout::parse_day(&inputs.last_day)?,
    );
    let (lo, hi) = (drive::close_of(first), drive::close_of(last) + 1);

    let mut ours: Keyed = BTreeMap::new();
    let text = std::fs::read_to_string(history.join(&inputs.file))
        .map_err(|e| format!("{}: {e}", inputs.file))?;
    for line in text.lines() {
        let row: Line = serde_json::from_str(line).map_err(|e| format!("{}: {e}", inputs.file))?;
        ours.insert(
            (row.measure, row.ticker_i, row.asof_micros),
            (row.value, row.absent),
        );
    }
    // The live side: per key, the row computed last (a redo sits beside
    // what it repaired).
    let mut theirs: Keyed = BTreeMap::new();
    let mut latest: BTreeMap<(String, String, i64), i64> = BTreeMap::new();
    for row in store::signal_rows(&live.join("tape"), &inputs.signal, lo, hi)? {
        if row.horizon != inputs.horizon || row.ticker_j.is_some() {
            continue;
        }
        let key = (row.measure.clone(), row.ticker_i.clone(), row.asof_micros);
        if latest.get(&key).is_some_and(|c| *c > row.computed_micros) {
            continue;
        }
        latest.insert(key.clone(), row.computed_micros);
        theirs.insert(key, (row.value, row.absent));
    }

    let instruments = |k: &Keyed| -> std::collections::BTreeSet<String> {
        k.keys().map(|(_, t, _)| t.clone()).collect()
    };
    let (ih, il) = (instruments(&ours), instruments(&theirs));
    let shared: std::collections::BTreeSet<&String> = ih.intersection(&il).collect();
    // The days both exist: from the later side's first to the earlier side's
    // last. Inside it a day one side lacks is stated, not dropped.
    let span = |k: &Keyed| -> Option<(i64, i64)> {
        let mut asofs = k.keys().map(|(_, _, a)| *a);
        let first = asofs.next()?;
        Some(asofs.fold((first, first), |(lo, hi), a| (lo.min(a), hi.max(a))))
    };
    let overlap = match (span(&ours), span(&theirs)) {
        (Some((a, b)), Some((c, d))) if a.max(c) <= b.min(d) => Some((a.max(c), b.min(d))),
        _ => None,
    };
    let inside = |asof: &i64| overlap.is_some_and(|(lo, hi)| (lo..=hi).contains(asof));
    let days_compared = overlap.map_or(0, |(lo, hi)| ((hi - lo) / DAY + 1) as usize);

    let day = |asof: i64| crate::layout::day_text(asof.div_euclid(DAY) - 1);
    let mut cells: BTreeMap<String, BTreeMap<String, Cell>> = BTreeMap::new();
    for (key @ (measure, ticker, asof), (value, _)) in &ours {
        if !shared.contains(ticker) || !inside(asof) {
            continue;
        }
        let cell = cells
            .entry(measure.clone())
            .or_default()
            .entry(ticker.clone())
            .or_default();
        match theirs.get(key) {
            None => cell.history_only.push(day(*asof)),
            // A day a gap reaches that the archive could not compute is the
            // live side's alone, with the gap as the reason.
            Some((Some(_), _))
                if value.is_none() && gap_for(&inputs.gaps, ticker, *asof).is_some() =>
            {
                let g = gap_for(&inputs.gaps, ticker, *asof).expect("a gap");
                cell.live_only.push((
                    day(*asof),
                    Some(format!("archive gap {} to {} ({})", g.from, g.to, g.cause)),
                ));
            }
            Some((live, _)) => {
                cell.both += 1;
                match (value, live) {
                    (Some(a), Some(b)) => {
                        let d = relative(*a, *b);
                        if d <= tolerance {
                            cell.agree += 1;
                        }
                        if cell.largest_on.is_none() || d > cell.largest {
                            cell.largest = d;
                            cell.largest_on = Some(day(*asof));
                        }
                    }
                    (None, None) => cell.agree += 1,
                    _ => cell.value_on_one_side += 1,
                }
            }
        }
    }
    for key @ (measure, ticker, asof) in theirs.keys() {
        if !shared.contains(ticker) || !inside(asof) || ours.contains_key(key) {
            continue;
        }
        let why = gap_for(&inputs.gaps, ticker, *asof)
            .map(|g| format!("archive gap {} to {} ({})", g.from, g.to, g.cause));
        cells
            .entry(measure.clone())
            .or_default()
            .entry(ticker.clone())
            .or_default()
            .live_only
            .push((day(*asof), why));
    }
    Ok(Report {
        signal: inputs.signal,
        tolerance,
        first_day: overlap.map(|(lo, _)| day(lo)),
        last_day: overlap.map(|(_, hi)| day(hi)),
        days_compared,
        cells,
        only_history_instruments: ih.difference(&il).cloned().collect(),
        only_live_instruments: il.difference(&ih).cloned().collect(),
    })
}

/// The report as a table: one line per measure and instrument.
pub fn table(r: &Report) -> String {
    let mut out = format!(
        "{} over {} days both hold ({} to {}), tolerance {:e} relative\n\
         {:<14} {:<9} {:>5} {:>6} {:>5} {:>11} {:>11} {:>5} {:>5}\n",
        r.signal,
        r.days_compared,
        r.first_day.as_deref().unwrap_or("-"),
        r.last_day.as_deref().unwrap_or("-"),
        r.tolerance,
        "measure",
        "ticker",
        "both",
        "agree",
        "1side",
        "largest",
        "on",
        "hist",
        "live"
    );
    for (measure, by) in &r.cells {
        for (ticker, c) in by {
            out.push_str(&format!(
                "{:<14} {:<9} {:>5} {:>6} {:>5} {:>11.3e} {:>11} {:>5} {:>5}\n",
                measure,
                ticker,
                c.both,
                c.agree,
                c.value_on_one_side,
                c.largest,
                c.largest_on.as_deref().unwrap_or("-"),
                c.history_only.len(),
                c.live_only.len()
            ));
        }
    }
    if !r.only_history_instruments.is_empty() {
        out.push_str(&format!(
            "recomputed only: {}\n",
            r.only_history_instruments.join(", ")
        ));
    }
    if !r.only_live_instruments.is_empty() {
        out.push_str(&format!(
            "live only: {}\n",
            r.only_live_instruments.join(", ")
        ));
    }
    out
}
