//! `galata-signals-history`: a signal's history, recomputed from the crypto
//! archive's Hyperliquid 1m bars by the calculator the lane runs
//! (`add-signal-history-from-archive`).
//!
//! ```text
//!   galata-signals-history layout --archive <root> --scratch <new folder>
//!       [--instruments A,B] [--from <day>] [--to <day>]
//!   galata-signals-history realvol --scratch <scratch root> --out <folder>
//!       [--from <day>] [--to <day>] [--workers <n>]
//!   galata-signals-history compare --history <folder> --live <scratch root> --tolerance <relative>
//! ```
//!
//! `layout` lays the archive's bars out as a tape in a new scratch root that
//! carries the `SCRATCH` marker. `realvol` computes the signal as of each UTC
//! day's close over that root, each row stamped with the instant the lane
//! would have computed it, into files a backtest's slice carries. `compare`
//! states, per measure and instrument, how a history agrees with the live
//! rows in a scratch copy of the tape's signals, and writes the report beside
//! the history as `compare.json`. None writes under the archive or the
//! record. A development tool: built only with `--features history`, in no
//! image.
//!
//! ```text
//!   0   done          1   broken          2   bad argument, or refused
//! ```

mod archive;
mod compare;
mod drive;
mod layout;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::process::ExitCode;

const DONE: u8 = 0;
const BROKEN: u8 = 1;
const BAD_ARGUMENT: u8 = 2;

fn usage() -> ExitCode {
    eprintln!(
        "usage: galata-signals-history layout --archive <root> --scratch <new folder> \
         [--instruments A,B] [--from <YYYY-MM-DD>] [--to <YYYY-MM-DD>]\n       \
         galata-signals-history <signal> --scratch <scratch root> --out <folder> \
         [--from <YYYY-MM-DD>] [--to <YYYY-MM-DD>] [--workers <n>]\n       \
         galata-signals-history compare --history <folder> --live <scratch root> --tolerance <relative>"
    );
    ExitCode::from(BAD_ARGUMENT)
}

fn refused(why: impl std::fmt::Display) -> ExitCode {
    eprintln!("galata-signals-history: refused: {why}");
    ExitCode::from(BAD_ARGUMENT)
}

/// The flags after the command, each with its value.
fn flags(args: &[String]) -> Option<std::collections::BTreeMap<String, String>> {
    let mut out = std::collections::BTreeMap::new();
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let value = it.next()?;
        if !flag.starts_with("--") || out.insert(flag.clone(), value.clone()).is_some() {
            return None;
        }
    }
    Some(out)
}

fn day_flag(
    flags: &std::collections::BTreeMap<String, String>,
    name: &str,
) -> Result<Option<i64>, String> {
    flags.get(name).map(|d| layout::parse_day(d)).transpose()
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(command) = args.first().cloned() else {
        return usage();
    };
    let Some(flags) = flags(&args[1..]) else {
        return usage();
    };
    let known = |allowed: &[&str]| flags.keys().all(|k| allowed.contains(&k.as_str()));
    let (from, to) = match (day_flag(&flags, "--from"), day_flag(&flags, "--to")) {
        (Ok(f), Ok(t)) => (f, t),
        (Err(e), _) | (_, Err(e)) => return refused(e),
    };
    if command == "layout" {
        if !known(&["--archive", "--scratch", "--instruments", "--from", "--to"]) {
            return usage();
        }
        let (Some(root), Some(scratch)) = (flags.get("--archive"), flags.get("--scratch")) else {
            return usage();
        };
        let archive = match archive::Archive::open(&PathBuf::from(root)) {
            Ok(a) => a,
            Err(e) => return refused(e),
        };
        let asked = layout::Asked {
            instruments: flags
                .get("--instruments")
                .map(|list| list.split(',').map(str::to_string).collect()),
            first_day: from,
            last_day: to,
        };
        let started = std::time::Instant::now();
        return match layout::layout(&archive, &PathBuf::from(scratch), &asked) {
            Ok(inputs) => {
                for (ticker, c) in &inputs.bars {
                    println!(
                        "{ticker}: {} 1m bars, {} 1h bars, {} left out in stated gaps",
                        c.bars_1m, c.bars_1h, c.left_in_gaps
                    );
                }
                println!(
                    "laid out {} instruments, {} to {}, from {} archive files, in {:.1} s",
                    inputs.instruments.len(),
                    inputs.first_day,
                    inputs.last_day,
                    inputs.files.len(),
                    started.elapsed().as_secs_f64()
                );
                ExitCode::from(DONE)
            }
            Err(e) => refused(e),
        };
    }
    if command == "compare" {
        if !known(&["--history", "--live", "--tolerance"]) {
            return usage();
        }
        let (Some(history), Some(live), Some(tolerance)) = (
            flags.get("--history"),
            flags.get("--live"),
            flags.get("--tolerance"),
        ) else {
            return usage();
        };
        let Ok(tolerance) = tolerance.parse::<f64>() else {
            return refused(format!("--tolerance {tolerance}: a number"));
        };
        let history = PathBuf::from(history);
        return match compare::compare(&history, &PathBuf::from(live), tolerance) {
            Ok(report) => {
                print!("{}", compare::table(&report));
                let text = match serde_json::to_string_pretty(&report) {
                    Ok(t) => t + "\n",
                    Err(e) => return refused(e),
                };
                if let Err(e) = std::fs::write(history.join("compare.json"), text) {
                    eprintln!("galata-signals-history: broken: {e}");
                    return ExitCode::from(BROKEN);
                }
                ExitCode::from(DONE)
            }
            Err(e) => refused(e),
        };
    }
    if let Err(e) = drive::schedule(&command) {
        return refused(e);
    }
    if !known(&["--scratch", "--out", "--from", "--to", "--workers"]) {
        return usage();
    }
    let (Some(scratch), Some(out)) = (flags.get("--scratch"), flags.get("--out")) else {
        return usage();
    };
    let workers = match flags.get("--workers").map(|w| w.parse::<usize>()) {
        None => 4,
        Some(Ok(n)) if n >= 1 => n,
        Some(_) => return refused("--workers is a count of at least 1"),
    };
    let asked = drive::Asked {
        first_day: from,
        last_day: to,
        workers,
    };
    let started = std::time::Instant::now();
    match drive::run(
        &command,
        &PathBuf::from(scratch),
        &PathBuf::from(out),
        &asked,
    ) {
        Ok(done) => {
            let i = &done.inputs;
            println!(
                "{}: {} days ({} computed, {} kept), {} rows, {} with a value, in {:.1} s",
                i.signal,
                i.days,
                done.computed,
                done.kept,
                i.rows,
                i.rows_with_a_value,
                started.elapsed().as_secs_f64()
            );
            for (reason, by) in &i.absent {
                println!("absent: {} rows: {reason}", by.values().sum::<usize>());
            }
            println!("wrote {}/{}", out, i.file);
            ExitCode::from(DONE)
        }
        Err(e) if e.starts_with("the tape") || e.contains("cannot be read") => {
            eprintln!("galata-signals-history: broken: {e}");
            ExitCode::from(BROKEN)
        }
        Err(e) => refused(e),
    }
}
