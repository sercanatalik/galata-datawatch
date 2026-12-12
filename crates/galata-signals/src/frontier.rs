//! **How far the tape reaches**, and the hold a calculator reads under: the
//! rules of `py/signals/frontier.py`.
//!
//! The tape is the archive projected hourly, at :40, so at :15 it ends about
//! 35 minutes back: **an hour that closed at :00 is not yet whole on it.** A
//! calculator that took the clock's hour computed that hour from 40 of its 60
//! minutes, stored it, and never looked again (found 2026-09-29: every `basis`
//! hour absent, `flow` fitted on 40 minutes). So a calculator takes the last
//! whole period **before the tape's frontier** as well as before its instant.
//!
//! **And it reads under the tape's shared hold.** The same day, the :45 run
//! read the tape while the :40 projection was rewriting it: today's partition
//! already reached :40 while yesterday's still ended at the previous :40, so
//! the frontier said the hour was whole and the hour read 40 minutes. A
//! rebuild holds the tape exclusive for its whole run; [`held`] is the shared
//! side of the same lock, kept for the whole of a calculator's reads.
//!
//! Nothing here reads a clock: the run's instant is passed in.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// How long a calculator waits out a writer: a projection has taken 25
/// minutes under load, and galata-watch waits 50.
pub const PATIENCE: Duration = Duration::from_secs(50 * 60);

/// The `.parquet` files of a `date=` directory that are not still being
/// written (a temporary starts with a dot), in name order.
pub(crate) fn committed(dir: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.extension().is_some_and(|e| e == "parquet")
                && p.file_name()
                    .is_some_and(|n| !n.to_string_lossy().starts_with('.'))
        })
        .collect();
    out.sort();
    out
}

/// The `date=` directories of a dataset, in date order.
pub(crate) fn dates(dataset: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(dataset)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.is_dir()
                && p.file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with("date="))
        })
        .collect();
    out.sort();
    out
}

fn newest_receipt(path: &Path) -> Result<Option<i64>, String> {
    let at = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    let file = File::open(path).map_err(|e| at(&e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| at(&e))?;
    let schema = builder.parquet_schema();
    let index = (0..schema.num_columns())
        .find(|k| schema.column(*k).name() == "recv_micros")
        .ok_or_else(|| at(&"no recv_micros"))?;
    let mask = ProjectionMask::leaves(schema, [index]);
    let mut newest = None;
    for batch in builder.with_projection(mask).build().map_err(|e| at(&e))? {
        let batch = batch.map_err(|e| at(&e))?;
        let recv = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| at(&"recv_micros is not int64"))?;
        newest = newest.max(arrow::compute::max(recv));
    }
    Ok(newest)
}

/// The newest receipt time the tape holds, the least of it over `kinds`
/// (`"quotes"`, `"marks"`, ...); `None` when any of them holds nothing.
///
/// Only a dataset's last two days are read: the newest receipt is in one of
/// them, since a row is filed by its venue's day or, untimed, its receipt's.
pub fn frontier(tape_root: &Path, kinds: &[&str]) -> Result<Option<i64>, String> {
    let mut least: Option<i64> = None;
    for kind in kinds {
        let days = dates(&tape_root.join(format!("kind={kind}")));
        let mut newest = None;
        for day in days.iter().rev().take(2) {
            for file in committed(day) {
                newest = newest.max(newest_receipt(&file)?);
            }
        }
        let Some(newest) = newest else {
            return Ok(None);
        };
        least = Some(least.map_or(newest, |l: i64| l.min(newest)));
    }
    Ok(least)
}

/// The latest period end on the UTC grid at or before both the run's instant
/// and the tape's frontier. With no frontier, the instant's alone.
pub fn whole(now_micros: i64, width: i64, frontier: Option<i64>) -> i64 {
    let by_clock = now_micros.div_euclid(width) * width;
    match frontier {
        Some(end) => by_clock.min(end.div_euclid(width) * width),
        None => by_clock,
    }
}

/// The period a run computes: the one it named, checked, or the latest whole
/// one. A named period that is not a period's end, or that the tape does not
/// yet hold whole, is refused.
pub fn period(
    asof: Option<i64>,
    now_micros: i64,
    width: i64,
    frontier: Option<i64>,
) -> Result<i64, String> {
    let latest = whole(now_micros, width, frontier);
    let Some(asof) = asof else {
        return Ok(latest);
    };
    if asof.rem_euclid(width) != 0 {
        return Err(format!(
            "asof {asof} is not the end of a {}-minute period",
            width / 60_000_000
        ));
    }
    if asof > latest {
        return Err(format!(
            "asof {asof} is after the latest period the tape holds whole ({latest})"
        ));
    }
    Ok(asof)
}

/// The tape held shared, for as long as the value lives. A writer holding it
/// exclusive is waited out; past `patience` the wait ends in a refusal naming
/// the hold file, and nothing has been read.
pub fn held(tape_root: &Path, patience: Duration) -> Result<galata_segments::Hold, String> {
    galata_segments::wait(tape_root, galata_segments::Mode::Shared, patience).map_err(|e| {
        format!(
            "a writer held {} for over {} s: {e}",
            tape_root.join(galata_segments::HOLD_FILE).display(),
            patience.as_secs_f64()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000_000;
    const HOUR: i64 = 60 * MINUTE;

    #[test]
    fn an_hour_the_tape_does_not_yet_hold_whole() {
        // The run at 10:15, the tape reaching 09:40.
        let (now, end) = (10 * HOUR + 15 * MINUTE, 9 * HOUR + 40 * MINUTE);
        assert_eq!(whole(now, HOUR, Some(end)), 9 * HOUR);
    }

    #[test]
    fn the_tape_has_caught_up() {
        // The run at 10:45, the tape reaching 10:40.
        let (now, end) = (10 * HOUR + 45 * MINUTE, 10 * HOUR + 40 * MINUTE);
        assert_eq!(whole(now, HOUR, Some(end)), 10 * HOUR);
    }

    #[test]
    fn a_frontier_past_the_instant_does_not_reach_ahead() {
        assert_eq!(
            whole(10 * HOUR + 15 * MINUTE, HOUR, Some(12 * HOUR)),
            10 * HOUR
        );
        assert_eq!(whole(10 * HOUR + 15 * MINUTE, HOUR, None), 10 * HOUR);
    }

    #[test]
    fn a_named_period_is_checked() {
        let (now, end) = (10 * HOUR + 45 * MINUTE, Some(10 * HOUR + 40 * MINUTE));
        assert_eq!(period(None, now, HOUR, end), Ok(10 * HOUR));
        assert_eq!(period(Some(8 * HOUR), now, HOUR, end), Ok(8 * HOUR));
        assert!(
            period(Some(8 * HOUR + MINUTE), now, HOUR, end)
                .unwrap_err()
                .contains("not the end")
        );
        assert!(
            period(Some(11 * HOUR), now, HOUR, end)
                .unwrap_err()
                .contains("holds whole")
        );
    }
}
