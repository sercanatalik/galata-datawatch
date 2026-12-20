//! **The history driver** (`add-signal-history-from-archive`, D3 and D4): a
//! signal's own calculator, in process, as of each past period of a scratch
//! root's bars, each row stamped with the instant the lane's schedule would
//! have computed it.
//!
//! ```text
//!   <scratch>/tape (1h bars, read once)
//!        |
//!        +--> realvol::rows(bars, asof = a day's close, computed = asof + 15 min)
//!                 one day at a time, --workers at once
//!        v
//!   <out>/run.json               what the run is: its identity, written first
//!   <out>/days/<day>.jsonl       a day's rows, complete once renamed into place
//!   <out>/realvol.jsonl          every day's rows in computed order: the file a slice carries
//!   <out>/inputs.json            the inputs and the rows absent by reason, written last
//! ```
//!
//! A day's rows are the calculator's for that period and nothing else: the
//! driver names the period, and the calculator reads no bar closing after it
//! (`realvol::rows`). A row the calculator refuses is written absent with its
//! reason, as live.

use std::collections::BTreeMap;
use std::path::Path;

use galata_signals::calc::Run;
use galata_signals::rows::Row;
use galata_signals::{bars, realvol};
use serde::{Deserialize, Serialize};

use crate::archive::{DAY, FileRead, MINUTE};
use crate::layout::{self, GapOut, Inputs as Laid, MARKER, day_text};

const HOUR: i64 = 60 * MINUTE;

/// **A signal whose history this driver computes**: the period it is as of
/// and when the lane's schedule computes it after that period's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Schedule {
    pub signal: &'static str,
    pub horizon: &'static str,
    /// The period's width: each row is as of a period's end.
    pub width: i64,
    /// How long after the period's end the lane computes it.
    pub after: i64,
    /// The schedule in words, for the inputs.
    pub said: &'static str,
}

/// **The table of computed instants** (D4). Another signal is one more row,
/// once its calculator names a past period in process.
pub const SCHEDULES: &[Schedule] = &[Schedule {
    signal: realvol::SIGNAL,
    horizon: realvol::HORIZON,
    width: DAY,
    after: 15 * MINUTE,
    said: "as of each UTC day's close, computed at 00:15 UTC after it",
}];

/// The signals the lane computes whose history is not built here: their
/// calculators do not name a past period in process.
pub const NOT_YET: &[&str] = &[
    "varcov",
    "jumps",
    "macro",
    "carry",
    "basis",
    "cascade",
    "activity",
    "liquidity",
    "flow",
    "leadlag",
    "moments",
    "jump_risk",
];

/// The schedule of `signal`, or why it has none.
pub fn schedule(signal: &str) -> Result<Schedule, String> {
    if let Some(s) = SCHEDULES.iter().find(|s| s.signal == signal) {
        return Ok(*s);
    }
    if NOT_YET.contains(&signal) {
        return Err(format!(
            "{signal}: no history is computed for it: its calculator cannot name a past period \
             in process (history is built for {})",
            SCHEDULES
                .iter()
                .map(|s| s.signal)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Err(format!("{signal}: not a signal the lane computes"))
}

/// The instant a row as of `asof` is computed at.
pub fn computed(schedule: &Schedule, asof: i64) -> i64 {
    asof + schedule.after
}

/// **Why this root may not be read for history**, if it may not.
pub fn not_scratch(scratch: &Path) -> Option<String> {
    if !scratch.join(MARKER).is_file() {
        return Some(format!(
            "{} holds no {MARKER} marker: a history run reads only a scratch root \
             (`galata-signals-history layout` makes one), never the record",
            scratch.display()
        ));
    }
    if !scratch.join("tape").is_dir() {
        return Some(format!("{} holds no tape/", scratch.display()));
    }
    if !scratch.join("inputs.json").is_file() {
        return Some(format!(
            "{} holds no inputs.json: it was not laid out by galata-signals-history",
            scratch.display()
        ));
    }
    None
}

/// Why `out` may not be written to, if it may not.
fn not_output(out: &Path, scratch: &Path) -> Option<String> {
    let real = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    let tape = real(&scratch.join("tape"));
    if real(out).starts_with(&tape) || out.starts_with(scratch.join("tape")) {
        return Some(format!(
            "{} lies under the scratch root's tape",
            out.display()
        ));
    }
    // A folder holding a tape and no marker is a record.
    let mut at = Some(real(out));
    while let Some(dir) = at {
        if dir.join("tape").is_dir() && !dir.join(MARKER).is_file() {
            return Some(format!(
                "{} lies under {}, which holds a tape and no {MARKER} marker: the record is never written",
                out.display(),
                dir.display()
            ));
        }
        at = dir.parent().map(Path::to_path_buf);
    }
    None
}

/// One row as a history file holds it: the backtest's `SignalRow`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub signal: String,
    pub horizon: String,
    pub measure: String,
    pub ticker_i: String,
    pub ticker_j: Option<String>,
    pub h: i64,
    pub target_micros: i64,
    pub value: Option<f64>,
    pub absent: Option<String>,
    pub asof_micros: i64,
    pub computed_micros: i64,
    pub run_id: String,
}

impl From<&Row> for Line {
    fn from(r: &Row) -> Line {
        Line {
            signal: r.signal.clone(),
            horizon: r.horizon.clone(),
            measure: r.measure.clone(),
            ticker_i: r.ticker_i.clone(),
            ticker_j: r.ticker_j.clone(),
            h: r.h,
            target_micros: r.target_micros,
            value: r.value,
            absent: r.absent.clone(),
            asof_micros: r.asof_micros,
            computed_micros: r.computed_micros,
            run_id: r.run_id.clone(),
        }
    }
}

/// **What a run is**: written first, and held to on every rerun into the
/// same folder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identity {
    pub signal: String,
    pub first_day: String,
    pub code: String,
    /// The archive files the scratch root was laid out from.
    pub archive_files: Vec<FileRead>,
}

/// **`<out>/inputs.json`**, written last.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Inputs {
    pub signal: String,
    pub horizon: String,
    pub schedule: String,
    pub code: String,
    pub scratch: String,
    pub archive: String,
    pub archive_files: Vec<FileRead>,
    pub instruments: Vec<String>,
    pub first_day: String,
    pub last_day: String,
    pub days: usize,
    pub rows: usize,
    pub rows_with_a_value: usize,
    /// Rows absent, by reason with its figures taken out, then by instrument.
    pub absent: BTreeMap<String, BTreeMap<String, usize>>,
    /// Each instrument's first day with a value.
    pub first_value: BTreeMap<String, String>,
    pub partial_days: BTreeMap<String, Vec<String>>,
    pub gaps: Vec<GapOut>,
    /// The file a slice carries.
    pub file: String,
    pub file_sha256: String,
}

/// What a run is asked.
#[derive(Debug, Clone)]
pub struct Asked {
    pub first_day: Option<i64>,
    pub last_day: Option<i64>,
    pub workers: usize,
}

/// One day's rows for the period ending at the close of `day`: the driver's
/// only bound is the period it names.
pub fn day_rows(
    schedule: &Schedule,
    hourly: &BTreeMap<String, Vec<bars::Bar>>,
    day: i64,
    asof_of: impl Fn(i64) -> i64,
) -> Vec<Row> {
    let asof = asof_of(day);
    let run = Run {
        signal: schedule.signal,
        computed_micros: computed(schedule, asof),
        code: galata_signals::CODE.to_string(),
        asof: Some(asof),
        redo: true,
    };
    realvol::rows(hourly, asof, &run).0
}

/// The close of `day`: the period a day's rows are as of.
pub fn close_of(day: i64) -> i64 {
    (day + 1) * DAY
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

/// Write `bytes` to `path` whole: under a temporary name, then renamed.
fn put(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension("partial");
    std::fs::write(&tmp, bytes).map_err(|e| format!("{}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display()))
}

fn lines_of(rows: &[Row]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut out, &Line::from(row)).map_err(|e| e.to_string())?;
        out.push(b'\n');
    }
    Ok(out)
}

/// A reason with its figures taken out, so reasons that differ only in a
/// count are counted together.
pub fn reason_kind(reason: &str) -> String {
    let mut out = String::with_capacity(reason.len());
    let mut in_number = false;
    for c in reason.chars() {
        if c.is_ascii_digit() {
            if !in_number {
                out.push('N');
            }
            in_number = true;
        } else {
            in_number = false;
            out.push(c);
        }
    }
    out
}

/// What a finished run states.
#[derive(Debug)]
pub struct Done {
    pub inputs: Inputs,
    /// Days computed by this run; the others were kept.
    pub computed: usize,
    pub kept: usize,
}

/// **Run a signal's history** over a scratch root into `out`.
pub fn run(signal: &str, scratch: &Path, out: &Path, asked: &Asked) -> Result<Done, String> {
    let schedule = schedule(signal)?;
    if let Some(why) = not_scratch(scratch) {
        return Err(why);
    }
    if let Some(why) = not_output(out, scratch) {
        return Err(why);
    }
    let laid: Laid = read_json(&scratch.join("inputs.json"))?;
    let (lo, hi) = (
        layout::parse_day(&laid.first_day)?,
        layout::parse_day(&laid.last_day)?,
    );
    let first = asked.first_day.unwrap_or(lo);
    let last = asked.last_day.unwrap_or(hi);
    if first < lo || last > hi || last < first {
        return Err(format!(
            "the days {}..{} are not inside the scratch root's {}..{}",
            day_text(first),
            day_text(last),
            laid.first_day,
            laid.last_day
        ));
    }

    let identity = Identity {
        signal: signal.to_string(),
        first_day: day_text(first),
        code: galata_signals::CODE.to_string(),
        archive_files: laid.files.clone(),
    };
    std::fs::create_dir_all(out.join("days")).map_err(|e| format!("{}: {e}", out.display()))?;
    let run_file = out.join("run.json");
    if run_file.is_file() {
        let before: Identity = read_json(&run_file)?;
        if before != identity {
            let what = if before.signal != identity.signal {
                format!("it holds {}, not {}", before.signal, identity.signal)
            } else if before.archive_files != identity.archive_files {
                "the archive files it was made from have changed".to_string()
            } else if before.first_day != identity.first_day {
                format!("it starts {}, not {}", before.first_day, identity.first_day)
            } else {
                format!(
                    "it was computed by {}, this is {}",
                    before.code, identity.code
                )
            };
            return Err(format!(
                "{} holds another run ({what}): use another output folder",
                out.display()
            ));
        }
    } else {
        let text = serde_json::to_string_pretty(&identity).map_err(|e| e.to_string())? + "\n";
        put(&run_file, text.as_bytes())?;
    }

    let day_file = |day: i64| out.join("days").join(format!("{}.jsonl", day_text(day)));
    let todo: Vec<i64> = (first..=last).filter(|d| !day_file(*d).is_file()).collect();
    let kept = (last - first + 1) as usize - todo.len();

    if !todo.is_empty() {
        let hourly = bars::candles(&scratch.join("tape"), "1h", HOUR)?;
        let workers = asked.workers.max(1);
        for chunk in todo.chunks(workers * 4) {
            let computed: Vec<(i64, Vec<Row>)> = std::thread::scope(|s| {
                let handles: Vec<_> = chunk
                    .chunks(chunk.len().div_ceil(workers))
                    .map(|part| {
                        let hourly = &hourly;
                        s.spawn(move || {
                            part.iter()
                                .map(|d| (*d, day_rows(&schedule, hourly, *d, close_of)))
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|h| h.join().expect("a day's computation"))
                    .collect()
            });
            for (day, rows) in computed {
                put(&day_file(day), &lines_of(&rows)?)?;
            }
        }
    }

    // Every day's rows, in day order, which is computed order.
    let mut whole = Vec::new();
    let mut absent: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
    let mut first_value: BTreeMap<String, String> = BTreeMap::new();
    let (mut rows, mut valued) = (0usize, 0usize);
    let mut instruments = std::collections::BTreeSet::new();
    for day in first..=last {
        let bytes = std::fs::read(day_file(day)).map_err(|e| format!("{}: {e}", day_text(day)))?;
        for line in bytes.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            let row: Line = serde_json::from_slice(line)
                .map_err(|e| format!("{}: {e}", day_file(day).display()))?;
            rows += 1;
            instruments.insert(row.ticker_i.clone());
            match (&row.value, &row.absent) {
                (Some(_), _) => {
                    valued += 1;
                    first_value
                        .entry(row.ticker_i.clone())
                        .or_insert_with(|| day_text(day));
                }
                (None, Some(why)) => {
                    *absent
                        .entry(reason_kind(why))
                        .or_default()
                        .entry(row.ticker_i.clone())
                        .or_default() += 1;
                }
                (None, None) => {
                    return Err(format!(
                        "{}: a row with neither value nor reason",
                        day_file(day).display()
                    ));
                }
            }
        }
        whole.extend_from_slice(&bytes);
    }
    let file = format!("{signal}.jsonl");
    put(&out.join(&file), &whole)?;
    let (_, file_sha256) = crate::archive::digest(&out.join(&file))?;
    let window = |d: &String| layout::parse_day(d).is_ok_and(|d| (first..=last).contains(&d));
    let inputs = Inputs {
        signal: signal.to_string(),
        horizon: schedule.horizon.to_string(),
        schedule: schedule.said.to_string(),
        code: galata_signals::CODE.to_string(),
        scratch: scratch.display().to_string(),
        archive: laid.archive.clone(),
        archive_files: laid.files.clone(),
        instruments: instruments.into_iter().collect(),
        first_day: day_text(first),
        last_day: day_text(last),
        days: (last - first + 1) as usize,
        rows,
        rows_with_a_value: valued,
        absent,
        first_value,
        partial_days: laid
            .partial_days
            .iter()
            .map(|(t, days)| {
                (
                    t.clone(),
                    days.iter()
                        .filter(|d| window(d))
                        .cloned()
                        .collect::<Vec<_>>(),
                )
            })
            .filter(|(_, days)| !days.is_empty())
            .collect(),
        gaps: laid
            .gaps
            .iter()
            .filter(|g| g.to_micros > first * DAY && g.from_micros < close_of(last))
            .cloned()
            .collect(),
        file,
        file_sha256,
    };
    let text = serde_json::to_string_pretty(&inputs).map_err(|e| e.to_string())? + "\n";
    put(&out.join("inputs.json"), text.as_bytes())?;
    Ok(Done {
        computed: todo.len(),
        kept,
        inputs,
    })
}

/// A day's file of a run.
#[cfg(test)]
pub fn day_path(out: &Path, day: i64) -> std::path::PathBuf {
    out.join("days").join(format!("{}.jsonl", day_text(day)))
}

/// An instant as text.
#[cfg(test)]
pub fn when(micros: i64) -> String {
    galata_signals::calc::iso(micros)
}
