//! **The archive's bars laid out as a tape** in a scratch root
//! (`add-signal-history-from-archive`, D2), so a calculator reads them with
//! the reader it uses live.
//!
//! ```text
//!   archive (read only)                    <scratch>/
//!   crypto/candles_1m/year=/month=   -->     SCRATCH          the marker
//!   crypto/gaps, _catalog/coverage           inputs.json      written last
//!                                            tape/kind=candles/date=.../  1m and 1h
//! ```
//!
//! - Every bar is received at its close, so the tape's rule reads it closed,
//!   and carries the archive's trade count, so it is kept.
//! - No bar reaching into a gap the archive states for its instrument is laid
//!   out. An hourly bar is built from the 1m bars in its hour, as the venue's
//!   own hourly candle is built from the hour's trades: the archive holds a
//!   1m bar only for a minute with a trade, so a quiet minute does not stop
//!   its hour; nor does a gap, which leaves out only the minutes it reaches
//!   (D2, changed 2026-12-20).
//! - **Whole or not at all.** The root is built under a temporary name beside
//!   it and renamed into place at the end, so a layout that stops leaves no
//!   scratch root. A root is made once: an existing one is refused.
//! - The archive's files are digested before they are read and again after:
//!   a file that changed meanwhile refuses the layout.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use galata_datawatch::tape::{Row, Tape};
use galata_signals::calc;
use galata_wire::{Candle, Envelope, Event, Num, Ticker, Venue};
use serde::{Deserialize, Serialize};

use crate::archive::{self, Archive, DAY, FileRead, Gap, MINUTE};

/// The marker a scratch root holds; the record never has one.
pub const MARKER: &str = "SCRATCH";
/// The venue the bars are laid out under: the live tape's name for it.
pub const TAPE_VENUE: &str = "hyperliquid";
const HOUR: i64 = 60 * MINUTE;

/// What a layout is asked for.
#[derive(Debug, Clone, Default)]
pub struct Asked {
    /// The instruments; every one the archive holds bars of when `None`.
    pub instruments: Option<Vec<String>>,
    /// The first and last UTC day (days since 1970-01-01), both included;
    /// the instruments' own first and last bar days when `None`.
    pub first_day: Option<i64>,
    pub last_day: Option<i64>,
}

/// One instrument's bars as laid out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counted {
    pub bars_1m: u64,
    pub bars_1h: u64,
    /// 1m bars of the archive left out because a stated gap reaches them.
    pub left_in_gaps: u64,
}

/// **A scratch root's `inputs.json`**: what it was laid out from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Inputs {
    pub made_by: String,
    pub code: String,
    /// The archive root as given.
    pub archive: String,
    pub archive_venue: String,
    pub tape_venue: String,
    pub instruments: Vec<String>,
    pub first_day: String,
    pub last_day: String,
    /// Every archive file read, with its size and SHA-256.
    pub files: Vec<FileRead>,
    /// Each instrument's days the catalog marks `partial`, in the span.
    pub partial_days: BTreeMap<String, Vec<String>>,
    /// The gaps stated over the span, for the instruments laid out.
    pub gaps: Vec<GapOut>,
    pub bars: BTreeMap<String, Counted>,
}

/// A gap as the inputs state it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GapOut {
    pub instrument: Option<String>,
    pub from: String,
    pub to: String,
    pub from_micros: i64,
    pub to_micros: i64,
    pub cause: String,
}

impl From<&Gap> for GapOut {
    fn from(g: &Gap) -> GapOut {
        GapOut {
            instrument: g.instrument.clone(),
            from: calc::iso(g.from_micros),
            to: calc::iso(g.to_micros),
            from_micros: g.from_micros,
            to_micros: g.to_micros,
            cause: g.cause.clone(),
        }
    }
}

/// A day number as `YYYY-MM-DD`.
pub fn day_text(day: i64) -> String {
    calc::day(day * DAY)
}

/// `YYYY-MM-DD` as a day number.
pub fn parse_day(text: &str) -> Result<i64, String> {
    let date: jiff::civil::Date = text
        .parse()
        .map_err(|e| format!("{text}: not a day (YYYY-MM-DD): {e}"))?;
    let micros = date
        .to_zoned(jiff::tz::TimeZone::UTC)
        .map_err(|e| e.to_string())?
        .timestamp()
        .as_microsecond();
    Ok(micros.div_euclid(DAY))
}

/// A float the archive holds as the decimal it was read from, at the tape's
/// scale at most.
fn num(value: f64) -> Result<Num, String> {
    // `{}` on an f64 is its shortest decimal that reads back to it, never in
    // exponent form.
    Num::from_str(&format!("{value}"))
        .map(|n| n.round_dp(18).normalize())
        .map_err(|e| format!("{value}: {e}"))
}

fn real(path: &Path) -> PathBuf {
    // The nearest existing ancestor, canonical, with the rest appended: a
    // root not yet made is placed where it will be.
    let mut tail = Vec::new();
    let mut at = path.to_path_buf();
    loop {
        if let Ok(c) = at.canonicalize() {
            let mut out = c;
            for part in tail.iter().rev() {
                out.push(part);
            }
            return out;
        }
        match (at.file_name().map(|n| n.to_os_string()), at.parent()) {
            (Some(name), Some(parent)) => {
                tail.push(name);
                at = if parent.as_os_str().is_empty() {
                    PathBuf::from(".")
                } else {
                    parent.to_path_buf()
                };
            }
            _ => return path.to_path_buf(),
        }
    }
}

/// Why this root may not be laid out at, if it may not.
fn refuse_root(scratch: &Path, archive: &Archive) -> Option<String> {
    let (root, under) = (real(scratch), real(archive.root()));
    if root.starts_with(&under) {
        return Some(format!(
            "{} lies under the archive {}: the archive is only read",
            scratch.display(),
            archive.root().display()
        ));
    }
    if scratch.exists() {
        return Some(format!(
            "{} already exists: a scratch root is laid out once, into a new folder",
            scratch.display()
        ));
    }
    None
}

/// The instruments and days asked, checked against the catalog.
fn resolve(
    asked: &Asked,
    coverage: &BTreeMap<String, BTreeMap<i64, String>>,
) -> Result<(Vec<String>, i64, i64), String> {
    let held = |t: &str| {
        coverage
            .get(t)
            .is_some_and(|days| days.values().any(|s| s == "ok" || s == "partial"))
    };
    let instruments: Vec<String> = match &asked.instruments {
        Some(list) => {
            if let Some(missing) = list.iter().find(|t| !held(t)) {
                return Err(format!(
                    "the archive holds no {} bars of {missing}",
                    archive::VENUE
                ));
            }
            let mut list = list.clone();
            list.sort();
            list.dedup();
            list
        }
        None => coverage.keys().filter(|t| held(t)).cloned().collect(),
    };
    if instruments.is_empty() {
        return Err(format!(
            "the archive holds no {} bars at all",
            archive::VENUE
        ));
    }
    let held_days = instruments.iter().flat_map(|t| {
        coverage[t]
            .iter()
            .filter(|(_, s)| *s == "ok" || *s == "partial")
            .map(|(d, _)| *d)
    });
    let (lo, hi) = held_days.fold((i64::MAX, i64::MIN), |(lo, hi), d| (lo.min(d), hi.max(d)));
    let first = asked.first_day.unwrap_or(lo).max(lo);
    let last = asked.last_day.unwrap_or(hi).min(hi);
    if last < first {
        return Err(format!(
            "no day of {}..{} holds bars of the instruments asked (they are held {} to {})",
            asked.first_day.map_or("-".into(), day_text),
            asked.last_day.map_or("-".into(), day_text),
            day_text(lo),
            day_text(hi)
        ));
    }
    Ok((instruments, first, last))
}

/// One 1m or 1h bar as the tape holds a received candle.
fn row(
    seq: u64,
    ticker: &str,
    interval: &str,
    width: i64,
    bar: &archive::Bar,
) -> Result<Row, String> {
    let close_at = bar.ts + width;
    let envelope = Envelope::new(
        Venue::new(TAPE_VENUE).map_err(|e| e.to_string())?,
        Ticker::new(ticker).map_err(|e| format!("{ticker}: {e}"))?,
        Some(bar.ts),
        close_at,
        Event::Candle(Candle {
            interval: interval.into(),
            open: num(bar.open)?,
            high: num(bar.high)?,
            low: num(bar.low)?,
            close: num(bar.close)?,
            volume: num(bar.volume)?,
            trade_count: Some(bar.trades),
            is_final: true,
        }),
    )
    .stamped(seq);
    Ok(Row {
        stream_seq: seq,
        source_recv_micros: close_at,
        envelope,
    })
}

/// **Hourly bars from the 1m bars of each hour**, in order: open at the
/// first one's open, close at the last one's close. `minutes` are those laid
/// out, a gap's already left out; an hour holding none has no bar.
pub fn hours(minutes: &[archive::Bar]) -> Vec<archive::Bar> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < minutes.len() {
        let hour = minutes[i].ts.div_euclid(HOUR) * HOUR;
        let j = minutes[i..]
            .iter()
            .position(|b| b.ts >= hour + HOUR)
            .map_or(minutes.len(), |k| i + k);
        let bucket = &minutes[i..j];
        out.push(archive::Bar {
            ts: hour,
            open: bucket[0].open,
            high: bucket.iter().map(|b| b.high).fold(f64::MIN, f64::max),
            low: bucket.iter().map(|b| b.low).fold(f64::MAX, f64::min),
            close: bucket[bucket.len() - 1].close,
            volume: bucket.iter().map(|b| b.volume).sum(),
            trades: bucket.iter().map(|b| b.trades).sum(),
        });
        i = j;
    }
    out
}

/// **Lay the archive's bars out** as a tape in a new scratch root.
pub fn layout(archive: &Archive, scratch: &Path, asked: &Asked) -> Result<Inputs, String> {
    if let Some(why) = refuse_root(scratch, archive) {
        return Err(why);
    }
    let coverage = archive.coverage()?;
    let (instruments, first_day, last_day) = resolve(asked, &coverage)?;
    let (from, to) = (first_day * DAY, (last_day + 1) * DAY);

    // Every file the layout reads, digested before it is read.
    let mut paths: Vec<PathBuf> = archive
        .bar_files(from, to)
        .into_iter()
        .map(|(_, p)| p)
        .collect();
    paths.extend(archive.gap_files(from, to));
    paths.push(archive.coverage_file());
    let before: Vec<FileRead> = paths
        .iter()
        .map(|p| archive.read_of(p))
        .collect::<Result<_, _>>()?;

    let gaps = archive.gaps(from, to, &instruments)?;
    let partial_days: BTreeMap<String, Vec<String>> = instruments
        .iter()
        .filter_map(|t| {
            let days: Vec<String> = coverage[t]
                .range(first_day..=last_day)
                .filter(|(_, s)| *s == "partial")
                .map(|(d, _)| day_text(*d))
                .collect();
            (!days.is_empty()).then(|| (t.clone(), days))
        })
        .collect();

    let name = scratch
        .file_name()
        .ok_or_else(|| format!("{}: a scratch root is a folder", scratch.display()))?
        .to_string_lossy()
        .to_string();
    let parent = match scratch.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    std::fs::create_dir_all(&parent).map_err(|e| format!("{}: {e}", parent.display()))?;
    let building = parent.join(format!(".{name}.laying-out"));
    if building.exists() {
        return Err(format!(
            "{} exists: an earlier layout stopped partway; remove it and lay out again",
            building.display()
        ));
    }
    std::fs::create_dir(&building).map_err(|e| format!("{}: {e}", building.display()))?;
    let laid = lay(archive, &building, &instruments, from, to, &gaps);
    let bars = match laid {
        Ok(b) => b,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&building);
            return Err(e);
        }
    };

    let after: Vec<FileRead> = paths
        .iter()
        .map(|p| archive.read_of(p))
        .collect::<Result<_, _>>()?;
    if after != before {
        let _ = std::fs::remove_dir_all(&building);
        let changed: Vec<&str> = before
            .iter()
            .zip(&after)
            .filter(|(a, b)| a != b)
            .map(|(a, _)| a.path.as_str())
            .collect();
        return Err(format!(
            "the archive changed while it was read ({}): nothing laid out",
            changed.join(", ")
        ));
    }

    let inputs = Inputs {
        made_by: "galata-signals-history layout".into(),
        code: galata_signals::CODE.into(),
        archive: archive.root().display().to_string(),
        archive_venue: archive::VENUE.into(),
        tape_venue: TAPE_VENUE.into(),
        instruments,
        first_day: day_text(first_day),
        last_day: day_text(last_day),
        files: before,
        partial_days,
        gaps: gaps.iter().map(GapOut::from).collect(),
        bars,
    };
    let write = || -> Result<(), String> {
        std::fs::write(
            building.join(MARKER),
            "a scratch root: galata-signals-history layout\n",
        )
        .map_err(|e| e.to_string())?;
        let text = serde_json::to_string_pretty(&inputs).map_err(|e| e.to_string())? + "\n";
        std::fs::write(building.join("inputs.json"), text).map_err(|e| e.to_string())?;
        std::fs::rename(&building, scratch).map_err(|e| format!("{}: {e}", scratch.display()))
    };
    if let Err(e) = write() {
        let _ = std::fs::remove_dir_all(&building);
        return Err(e);
    }
    Ok(inputs)
}

/// Write the bars into the tape under `root`, a UTC day per commit.
fn lay(
    archive: &Archive,
    root: &Path,
    instruments: &[String],
    from: i64,
    to: i64,
    gaps: &[Gap],
) -> Result<BTreeMap<String, Counted>, String> {
    let mut tape = Tape::open(root.join("tape"));
    let mut counted: BTreeMap<String, Counted> = instruments
        .iter()
        .map(|t| (t.clone(), Counted::default()))
        .collect();
    let mut seq = 0u64;
    for (month, _) in archive.bar_files(from, to) {
        let bars = archive.month_bars(month, instruments, from, to)?;
        // Each instrument's bars outside every gap reaching them.
        let mut kept: BTreeMap<&str, Vec<archive::Bar>> = BTreeMap::new();
        for (ticker, all) in &bars {
            let c = counted.get_mut(ticker).expect("an instrument asked");
            let mut out = Vec::with_capacity(all.len());
            for bar in all {
                if gaps.iter().any(|g| g.reaches(ticker, bar.ts, MINUTE)) {
                    c.left_in_gaps += 1;
                } else {
                    out.push(*bar);
                }
            }
            kept.insert(ticker.as_str(), out);
        }
        // Day by day, every instrument, its 1m bars then its 1h bars.
        let mut days: Vec<i64> = kept
            .values()
            .flat_map(|b| b.iter().map(|b| b.ts.div_euclid(DAY)))
            .collect();
        days.sort_unstable();
        days.dedup();
        for day in days {
            let (lo, hi) = (day * DAY, (day + 1) * DAY);
            for (ticker, bars) in &kept {
                let start = bars.partition_point(|b| b.ts < lo);
                let end = bars.partition_point(|b| b.ts < hi);
                let today = &bars[start..end];
                let c = counted.get_mut(*ticker).expect("an instrument asked");
                for bar in today {
                    seq += 1;
                    tape.take(row(seq, ticker, "1m", MINUTE, bar)?);
                    c.bars_1m += 1;
                }
                for bar in hours(today) {
                    seq += 1;
                    tape.take(row(seq, ticker, "1h", HOUR, &bar)?);
                    c.bars_1h += 1;
                }
            }
            tape.commit()
                .map_err(|e| format!("the scratch tape refused {}: {e}", day_text(day)))?;
        }
    }
    Ok(counted)
}
