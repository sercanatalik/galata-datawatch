//! `galata-quant-signals <signal> --var <root> --config <signals.toml>`
//! `    [--now <ISO 8601>] [--asof <ISO 8601>] [--redo] [--out <file>]`
//!
//! Computes one signal from the tape under `<root>/tape` and commits it
//! there: `varcov`'s EWMA horizons (`add-galata-quant`) and its fitted ones
//! (`port-fitted-covariance-to-rust`), and the calculators without a fitted
//! model (`port-ten-signals-to-rust`). The one place this
//! crate reads the clock; `--now` sets it.
//!
//! **`--asof <period end>`** names the period to compute instead of the
//! latest whole one, and **`--redo`** computes it though it is stored: the
//! repair of a period stored short. A redo appends beside what it repairs.
//! `varcov` and `jumps` follow their bars' closes and take neither.
//!
//! **`--out <file>` writes the run's rows as a hand-off and commits
//! nothing**: the Arrow IPC file `py/signals` writes with its own `--out`.
//! The tape's signals are untouched and the cursor does not move, so the same
//! run can be made again, which is what `galata-signals-compare` needs of
//! both writers (`add-signal-tape-readers`, design D5). The lane never passes
//! it.
//!
//! ```text
//!   0   wrote rows       1   broken
//!   2   bad argument     3   nothing to do: nothing new, or skipped
//! ```

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use galata_signals::calc::{self, Fail, Outcome};
use galata_signals::{
    CODE, activity, bars, basis, carry, cascade, declared, flow, jumps, leadlag, liquidity,
    macro_signal, moments, realvol, store, varcov,
};

const DONE: u8 = 0;
const BROKEN: u8 = 1;
const BAD_ARGUMENT: u8 = 2;
const NOTHING: u8 = 3;

/// The period calculators: each signal's name and its one horizon.
const PERIODS: &[(&str, &str)] = &[
    (macro_signal::SIGNAL, "3h"),
    (carry::SIGNAL, "1h"),
    (basis::SIGNAL, "1h"),
    (cascade::SIGNAL, "1h"),
    (activity::SIGNAL, "1h"),
    (liquidity::SIGNAL, "1h"),
    (flow::SIGNAL, "1h"),
    (leadlag::SIGNAL, "1h"),
    (moments::SIGNAL, "1d"),
    (realvol::SIGNAL, realvol::HORIZON),
    (jumps::SIGNAL, jumps::HORIZON),
];
/// The signals that follow their bars' closes and take no named period.
const FOLLOW_BARS: [&str; 2] = ["varcov", jumps::SIGNAL];

fn usage() -> ExitCode {
    let names: Vec<&str> = FOLLOW_BARS
        .iter()
        .chain(PERIODS.iter().map(|(name, _)| name))
        .copied()
        .collect();
    eprintln!(
        "usage: galata-quant-signals <{}> --var <root> --config <signals.toml> \
         [--now <ISO 8601 with a zone>] [--asof <ISO 8601 with a zone>] [--redo] [--out <file>]",
        names.join("|")
    );
    ExitCode::from(BAD_ARGUMENT)
}

fn bad(why: impl std::fmt::Display) -> ExitCode {
    eprintln!("{why}");
    ExitCode::from(BAD_ARGUMENT)
}

fn instant(flag: &str, text: &str) -> Result<i64, ExitCode> {
    text.parse::<jiff::Timestamp>()
        .map(|t| t.as_microsecond())
        .map_err(|e| bad(format!("{flag} {text}: {e} (give it a zone)")))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(signal) = args.first().map(String::as_str) else {
        return usage();
    };
    let known = FOLLOW_BARS
        .iter()
        .chain(PERIODS.iter().map(|(name, _)| name))
        .find(|name| **name == signal);
    let Some(signal) = known.copied() else {
        return usage();
    };
    let (mut var, mut config, mut now, mut asof, mut out) = (None, None, None, None, None);
    let mut redo = false;
    let mut it = args[1..].iter();
    while let Some(flag) = it.next() {
        if flag == "--redo" {
            redo = true;
            continue;
        }
        let value = it.next();
        match (flag.as_str(), value) {
            ("--var", Some(v)) => var = Some(PathBuf::from(v)),
            ("--config", Some(v)) => config = Some(PathBuf::from(v)),
            ("--now", Some(v)) => now = Some(v.clone()),
            ("--asof", Some(v)) => asof = Some(v.clone()),
            ("--out", Some(v)) => out = Some(PathBuf::from(v)),
            _ => return usage(),
        }
    }
    let (Some(var), Some(config)) = (var, config) else {
        return usage();
    };
    let computed_micros = match now {
        Some(text) => match instant("--now", &text) {
            Ok(t) => t,
            Err(exit) => return exit,
        },
        // The clock, read once, here.
        None => jiff::Timestamp::now().as_microsecond(),
    };
    let asof = match asof {
        Some(text) => match instant("--asof", &text) {
            Ok(t) => Some(t),
            Err(exit) => return exit,
        },
        None => None,
    };
    if redo && asof.is_none() {
        return bad("--redo repairs one period: name it with --asof");
    }
    if asof.is_some() && FOLLOW_BARS.contains(&signal) {
        return bad(format!(
            "{signal} follows its bars' closes and takes no --asof"
        ));
    }
    let tape = var.join("tape");
    if !tape.is_dir() {
        return bad(format!("{} holds no tape/", var.display()));
    }
    let text = match std::fs::read_to_string(&config) {
        Ok(t) => t,
        Err(e) => return bad(format!("{}: {e}", config.display())),
    };
    if signal == "varcov" {
        let declared = match declared::read(&text) {
            Ok(d) => d,
            Err(e) => return bad(e),
        };
        return match run(&tape, &declared, computed_micros, out.as_deref()) {
            Ok(true) => ExitCode::from(DONE),
            Ok(false) => ExitCode::from(NOTHING),
            Err(e) => {
                eprintln!("galata-quant-signals varcov: {e}");
                ExitCode::from(BROKEN)
            }
        };
    }
    let run = calc::Run {
        signal,
        computed_micros,
        code: CODE.to_string(),
        asof,
        redo,
    };
    // The declaration is read, and refused, before the tape is.
    let calculator = match calculator(signal, &text) {
        Ok(c) => c,
        Err(e) => return bad(format!("{}: {e}", config.display())),
    };
    match period(&tape, &run, calculator, out.as_deref()) {
        Ok(true) => ExitCode::from(DONE),
        Ok(false) => ExitCode::from(NOTHING),
        Err(Fail::BadArgument(why)) => bad(format!("bad argument: {why}")),
        Err(Fail::Broken(why)) => {
            eprintln!("galata-quant-signals {signal}: broken: {why}");
            ExitCode::from(BROKEN)
        }
    }
}

/// One signal's calculator, its declaration read.
type Calculator = Box<dyn Fn(&Path, &calc::Run) -> Result<Outcome, Fail>>;

fn calculator(signal: &str, text: &str) -> Result<Calculator, String> {
    Ok(match signal {
        macro_signal::SIGNAL => {
            let declared = declared::macro_3h(text)?;
            Box::new(move |tape, run| macro_signal::compute(&declared, tape, run))
        }
        carry::SIGNAL => {
            let declared = declared::carry(text)?;
            Box::new(move |tape, run| carry::compute(&declared, tape, run))
        }
        basis::SIGNAL => {
            let declared = declared::carry(text)?;
            Box::new(move |tape, run| basis::compute(&declared, tape, run))
        }
        cascade::SIGNAL => {
            let declared = declared::carry(text)?;
            Box::new(move |tape, run| cascade::compute(&declared, tape, run))
        }
        moments::SIGNAL => {
            let declared = declared::carry(text)?;
            Box::new(move |tape, run| moments::compute(&declared, tape, run))
        }
        activity::SIGNAL => Box::new(activity::compute),
        liquidity::SIGNAL => Box::new(liquidity::compute),
        flow::SIGNAL => Box::new(flow::compute),
        leadlag::SIGNAL => Box::new(leadlag::compute),
        jumps::SIGNAL => Box::new(jumps::compute),
        realvol::SIGNAL => Box::new(realvol::compute),
        other => return Err(format!("{other} has no calculator here")),
    })
}

/// One run of a period calculator: computed under the tape's shared hold,
/// then committed, or handed off with `--out`.
fn period(
    tape: &Path,
    run: &calc::Run,
    calculator: Calculator,
    out: Option<&Path>,
) -> Result<bool, Fail> {
    let outcome = {
        // Held shared while reading, so a projection in progress is waited out.
        let _hold = galata_signals::frontier::held(tape, store::PATIENCE)?;
        calculator(tape, run)?
    };
    for line in &outcome.said {
        println!("{line}");
    }
    if outcome.rows.is_empty() {
        return Ok(false);
    }
    if let Some(out) = out {
        galata_signals::rows::hand_off(&outcome.rows, out)?;
        println!(
            "wrote {} rows to {}, committed nothing",
            outcome.rows.len(),
            out.display()
        );
        return Ok(true);
    }
    let horizon = PERIODS
        .iter()
        .find(|(name, _)| *name == run.signal)
        .map(|(_, horizon)| *horizon)
        .expect("a period calculator");
    match store::commit_period(
        tape,
        &store::Commit {
            signal: run.signal,
            horizon,
            computed_micros: run.computed_micros,
            run_id: &run.run_id(),
            code: &run.code,
            redo: run.redo,
        },
        outcome.rows,
        store::PATIENCE,
    )? {
        store::Committed::Written { rows, segments } => {
            println!(
                "committed {rows} rows, run {}, in {} segment(s)",
                run.run_id(),
                segments.len()
            );
            Ok(true)
        }
        store::Committed::Nothing => {
            println!("nothing to commit: another run stored this period meanwhile");
            Ok(false)
        }
    }
}

/// One run of `varcov`: its EWMA horizons, then its fitted ones.
fn run(
    tape: &Path,
    declared: &declared::Declared,
    computed_micros: i64,
    out: Option<&Path>,
) -> Result<bool, String> {
    for name in &declared.skipped {
        println!(
            "{name}: skipped, a fitted horizon awaiting its verdict (port-fitted-covariance-to-rust)"
        );
    }
    let run = varcov::Run {
        computed_micros,
        code: CODE.to_string(),
    };
    let mut rows = Vec::new();
    {
        // Held shared while reading, so a projection in progress is waited out.
        let _hold = galata_segments::wait(tape, galata_segments::Mode::Shared, store::PATIENCE)
            .map_err(|e| format!("the tape is held: {e}"))?;
        let stored = store::stored_asof(tape)?;
        let mut sources: std::collections::BTreeMap<
            String,
            std::collections::BTreeMap<String, Vec<bars::Bar>>,
        > = Default::default();
        for hz in &declared.ewma {
            if !sources.contains_key(&hz.bars) {
                let width = declared::width(&hz.bars).expect("declared::read checked it");
                sources.insert(hz.bars.clone(), bars::candles(tape, &hz.bars, width)?);
            }
            let fine = &sources[&hz.bars];
            let (fw, cw) = (
                declared::width(&hz.bars).expect("checked"),
                declared::width(&hz.name).expect("checked"),
            );
            let built = if fw == cw {
                fine.clone()
            } else {
                fine.iter()
                    .map(|(t, b)| (t.clone(), bars::build(b, fw, cw)))
                    .filter(|(_, b)| !b.is_empty())
                    .collect()
            };
            let outcome = varcov::compute(
                hz,
                &bars::log_returns(&built),
                stored.get(&hz.name).copied(),
                &run,
            );
            println!("{}", outcome.said);
            rows.extend(outcome.rows);
        }
        let mut critical = galata_signals::fitted::Critical::default();
        for hz in &declared.fitted {
            if !sources.contains_key(&hz.bars) {
                let width = declared::width(&hz.bars).expect("declared::read checked it");
                sources.insert(hz.bars.clone(), bars::candles(tape, &hz.bars, width)?);
            }
            let fine = &sources[&hz.bars];
            let (fw, cw) = (
                declared::width(&hz.bars).expect("checked"),
                declared::width(&hz.name).expect("checked"),
            );
            let built = if fw == cw {
                fine.clone()
            } else {
                fine.iter()
                    .map(|(t, b)| (t.clone(), bars::build(b, fw, cw)))
                    .filter(|(_, b)| !b.is_empty())
                    .collect()
            };
            let outcome = galata_signals::fitted::compute(
                hz,
                &bars::log_returns(&built),
                stored.get(&hz.name).copied(),
                &run,
                &mut critical,
            );
            println!("{}", outcome.said);
            rows.extend(outcome.rows);
        }
    }
    if rows.is_empty() {
        return Ok(false);
    }
    if let Some(out) = out {
        galata_signals::rows::hand_off(&rows, out)?;
        println!(
            "wrote {} rows to {}, committed nothing",
            rows.len(),
            out.display()
        );
        return Ok(true);
    }
    match store::commit(
        tape,
        rows,
        computed_micros,
        &run.run_id(),
        &run.code,
        store::PATIENCE,
    )? {
        store::Committed::Written { rows, segments } => {
            println!("committed {rows} rows in {} segment(s)", segments.len());
            Ok(true)
        }
        store::Committed::Nothing => {
            println!("nothing to commit: another run stored these horizons meanwhile");
            Ok(false)
        }
    }
}
