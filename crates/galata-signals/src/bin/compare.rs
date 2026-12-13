//! `galata-signals-compare <signal> --var <scratch root> --config <signals.toml> --now <ISO 8601>`
//! `    [--asof <ISO 8601>] [--horizons a,b] [--tolerance 1e-12] [--floor 0]`
//! `    [--fitted a,b --fitted-tolerance 1e-10] [--reported 5m,1h,4h]`
//! `    [--record <root>]... [--python <cmd>] [--rust <cmd>]`
//!
//! **`--asof <period end>`** has both compute that period, stored or not
//! (each is given `--asof … --redo`): how a span of stored periods is
//! compared one by one. `varcov` and `jumps` follow their bars and take none.
//!
//! **`--floor <absolute>`** lets two numbers no further apart than it agree
//! whatever their relative difference, for a figure that sits at zero. At
//! most 1e-9; the report counts the pairs that agreed only by it.
//!
//! **`--fitted <measures> --fitted-tolerance <relative>`** holds the named
//! measures, which come out of a least-squares fit, to their own tolerance,
//! at most 1e-8; every other measure keeps `--tolerance`. Given together or
//! not at all; the report states both and the largest difference under each.
//!
//! **`--reported <horizons>`** measures the named horizons' fitted figures
//! and reports their largest differences, without failing on them: two fits
//! find their own optimum, and a fitted model is accepted by its re-run, not
//! by a tolerance (`port-fitted-covariance-to-rust`, D6). Their keys, absent
//! reasons, spans, model and the words of their params are still held
//! exactly; their turbulence, which no model makes, at `--tolerance`.
//!
//! Runs `py/signals`' calculator and this crate's for one signal at one
//! instant, each to a hand-off under `<root>/compare/`, and compares the rows
//! (`galata_signals::compare`). Neither commits: the root's tape is left as
//! it was found, so the same comparison can be run again.
//!
//! **Never on the record.** The root must hold a `SCRATCH` marker, which
//! `scripts/make-scratch-root.sh` writes and the record never has. It is
//! refused when it is a root named as the record (`--record`, or
//! `GALATA_VAR`), and when a writer holds its tape.
//!
//! A development tool: it needs `py/signals`' environment, is not in the
//! flows image, and goes when `py/signals` does.
//!
//! ```text
//!   0   the writers agree          1   they differ, or one did not run
//!   2   bad argument, or refused   3   no rows compared: both had nothing to do
//! ```

use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use galata_signals::{compare, rows};

const AGREE: u8 = 0;
const DIFFER: u8 = 1;
const BAD_ARGUMENT: u8 = 2;
const NOTHING: u8 = 3;

/// The marker a scratch root holds.
const MARKER: &str = "SCRATCH";

fn usage() -> ExitCode {
    eprintln!(
        "usage: galata-signals-compare <signal> --var <scratch root> --config <signals.toml> --now <ISO 8601 with a zone> \
         [--asof <ISO 8601 with a zone>] [--horizons a,b] [--tolerance 1e-12] [--floor 0] \
         [--fitted a,b --fitted-tolerance 1e-10] [--reported 5m,1h,4h] [--record <root>]... [--python <cmd>] [--rust <cmd>]"
    );
    ExitCode::from(BAD_ARGUMENT)
}

fn refuse(why: String) -> ExitCode {
    eprintln!("galata-signals-compare: refused: {why}");
    ExitCode::from(BAD_ARGUMENT)
}

fn same_place(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Why this root may not be compared on, if it may not.
fn not_scratch(var: &Path, records: &[PathBuf]) -> Option<String> {
    if let Some(record) = records.iter().find(|r| same_place(var, r)) {
        return Some(format!(
            "{} is the record ({}): a comparison runs on a scratch root",
            var.display(),
            record.display()
        ));
    }
    if !var.join(MARKER).is_file() {
        return Some(format!(
            "{} holds no {MARKER} marker: make a scratch root with scripts/make-scratch-root.sh",
            var.display()
        ));
    }
    let tape = var.join("tape");
    if !tape.is_dir() {
        return Some(format!("{} holds no tape/", var.display()));
    }
    // A writer of the tape holds it exclusive; a scratch root has none.
    if tape.join(galata_segments::HOLD_FILE).exists()
        && let Err(e) = galata_segments::hold_shared(&tape)
    {
        return Some(format!("a writer holds {}: {e}", tape.display()));
    }
    None
}

/// What one calculator did.
enum Ran {
    Wrote(Vec<rows::Row>),
    Nothing,
    Failed(String),
}

/// `now_micros` is how a hand-off is known to be this run's: both calculators
/// stamp every row with the instant they were given. A file left by an
/// earlier comparison is told apart by that, so nothing is deleted here.
fn run(name: &str, mut command: Command, out: &Path, now_micros: i64) -> Ran {
    let output = match command.output() {
        Ok(o) => o,
        Err(e) => {
            return Ran::Failed(format!(
                "{name} did not start ({:?}): {e}",
                command.get_program()
            ));
        }
    };
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for line in said.lines() {
        println!("  {name}: {line}");
    }
    match output.status.code() {
        Some(0) => match rows::read_hand_off(out) {
            Ok(rows) if rows.iter().any(|r| r.computed_micros != now_micros) => {
                Ran::Failed(format!(
                    "{name} said it wrote rows, and {} holds rows of another instant: not this run's",
                    out.display()
                ))
            }
            Ok(rows) => Ran::Wrote(rows),
            Err(e) => Ran::Failed(format!(
                "{name} said it wrote rows, and its hand-off cannot be read: {e}"
            )),
        },
        Some(3) => Ran::Nothing,
        code => Ran::Failed(format!(
            "{name} ended with status {}: {}",
            code.map_or("none".to_string(), |c| c.to_string()),
            said.lines().last().unwrap_or("it said nothing")
        )),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(signal) = args.first().filter(|s| !s.starts_with("--")) else {
        return usage();
    };
    let (mut var, mut config, mut now) = (None, None, None);
    let (mut horizons, mut tolerance, mut floor) = (None, compare::TOLERANCE, 0.0);
    let mut asof = None;
    let (mut fitted, mut fitted_tolerance) = (None, None);
    let mut reported: Option<Vec<String>> = None;
    let (mut python, mut rust) = (None, None);
    let mut records: Vec<PathBuf> = std::env::var_os("GALATA_VAR")
        .map(PathBuf::from)
        .into_iter()
        .collect();
    let mut it = args[1..].iter();
    while let Some(flag) = it.next() {
        let value = it.next();
        match (flag.as_str(), value) {
            ("--var", Some(v)) => var = Some(PathBuf::from(v)),
            ("--config", Some(v)) => config = Some(PathBuf::from(v)),
            ("--now", Some(v)) => now = Some(v.clone()),
            ("--horizons", Some(v)) => {
                horizons = Some(
                    v.split(',')
                        .map(|h| h.trim().to_string())
                        .collect::<Vec<_>>(),
                )
            }
            ("--tolerance", Some(v)) => match v.parse::<f64>() {
                Ok(t) if t >= 0.0 => tolerance = t,
                _ => {
                    eprintln!("--tolerance {v}: not a tolerance");
                    return ExitCode::from(BAD_ARGUMENT);
                }
            },
            ("--floor", Some(v)) => match v.parse::<f64>() {
                Ok(f) if (0.0..=compare::MAX_FLOOR).contains(&f) => floor = f,
                _ => {
                    eprintln!(
                        "--floor {v}: not an absolute floor (0 to {:e})",
                        compare::MAX_FLOOR
                    );
                    return ExitCode::from(BAD_ARGUMENT);
                }
            },
            ("--fitted", Some(v)) => {
                fitted = Some(
                    v.split(',')
                        .map(|m| m.trim().to_string())
                        .collect::<Vec<_>>(),
                )
            }
            ("--fitted-tolerance", Some(v)) => match v.parse::<f64>() {
                Ok(t) if (0.0..=compare::MAX_FITTED).contains(&t) => fitted_tolerance = Some(t),
                _ => {
                    eprintln!(
                        "--fitted-tolerance {v}: not a fitted tolerance (0 to {:e})",
                        compare::MAX_FITTED
                    );
                    return ExitCode::from(BAD_ARGUMENT);
                }
            },
            ("--reported", Some(v)) => {
                reported = Some(v.split(',').map(|h| h.trim().to_string()).collect())
            }
            ("--asof", Some(v)) => asof = Some(v.clone()),
            ("--record", Some(v)) => records.push(PathBuf::from(v)),
            ("--python", Some(v)) => python = Some(PathBuf::from(v)),
            ("--rust", Some(v)) => rust = Some(PathBuf::from(v)),
            _ => return usage(),
        }
    }
    let (Some(var), Some(config)) = (var, config) else {
        return usage();
    };
    let fitted = match (fitted, fitted_tolerance) {
        (Some(measures), Some(tolerance)) => Some(compare::Fitted {
            measures,
            tolerance,
        }),
        (None, None) => None,
        _ => {
            eprintln!("--fitted and --fitted-tolerance are given together");
            return ExitCode::from(BAD_ARGUMENT);
        }
    };
    // One instant, given to both: without it each would read its own clock.
    let Some(now) = now else {
        eprintln!("--now is required: both calculators are given the same computed time");
        return ExitCode::from(BAD_ARGUMENT);
    };
    let now_micros = match now.parse::<jiff::Timestamp>() {
        Ok(t) => t.as_microsecond(),
        Err(e) => {
            eprintln!("--now {now}: {e} (give it a zone)");
            return ExitCode::from(BAD_ARGUMENT);
        }
    };
    // A named period is computed again by both, stored or not. The signals
    // that follow their bars' closes have no period to name.
    if let Some(asof) = &asof {
        if let Err(e) = asof.parse::<jiff::Timestamp>() {
            eprintln!("--asof {asof}: {e} (give it a zone)");
            return ExitCode::from(BAD_ARGUMENT);
        }
        if matches!(signal.as_str(), "varcov" | "jumps") {
            eprintln!("{signal} follows its bars' closes and takes no --asof");
            return ExitCode::from(BAD_ARGUMENT);
        }
    }
    if let Some(why) = not_scratch(&var, &records) {
        return refuse(why);
    }

    // py/signals' console command, in its own environment, as the lane's
    // runner finds it; this crate's calculator, beside this binary.
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let python = python.unwrap_or_else(|| repo.join("py/signals/.venv/bin/galata-signals"));
    let rust = rust.unwrap_or_else(|| {
        std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(|d| d.join("galata-quant-signals")))
            .unwrap_or_else(|| PathBuf::from("galata-quant-signals"))
    });
    let staging = var.join("compare");
    let (py_out, rs_out) = (staging.join("python.arrow"), staging.join("rust.arrow"));
    let command = |program: &Path, out: &Path| {
        let mut c = Command::new(program);
        c.arg(signal)
            .arg("--var")
            .arg(&var)
            .arg("--config")
            .arg(&config);
        c.arg("--now").arg(&now).arg("--out").arg(out);
        if let Some(asof) = &asof {
            c.arg("--asof").arg(asof).arg("--redo");
        }
        c
    };
    match &asof {
        Some(asof) => println!("{signal} for {asof} at {now} on {}", var.display()),
        None => println!("{signal} at {now} on {}", var.display()),
    }
    let py = run("python", command(&python, &py_out), &py_out, now_micros);
    let rs = run("rust", command(&rust, &rs_out), &rs_out, now_micros);

    let (py_rows, rs_rows) = match (py, rs) {
        (Ran::Failed(why), _) | (_, Ran::Failed(why)) => {
            println!("{why}\nno comparison: a writer did not run");
            return ExitCode::from(DIFFER);
        }
        (Ran::Nothing, Ran::Nothing) => {
            println!("no rows compared: both calculators had nothing to do");
            return ExitCode::from(NOTHING);
        }
        (Ran::Nothing, Ran::Wrote(rows)) => {
            println!(
                "python had nothing to do and rust wrote {} rows\nthe writers differ",
                rows.len()
            );
            return ExitCode::from(DIFFER);
        }
        (Ran::Wrote(rows), Ran::Nothing) => {
            println!(
                "rust had nothing to do and python wrote {} rows\nthe writers differ",
                rows.len()
            );
            return ExitCode::from(DIFFER);
        }
        (Ran::Wrote(p), Ran::Wrote(r)) => (p, r),
    };
    let report = compare::compare_reported(
        &py_rows,
        &rs_rows,
        horizons.as_deref(),
        tolerance,
        floor,
        fitted,
        reported,
    );
    print!("{}", report.text());
    ExitCode::from(if report.agrees() { AGREE } else { DIFFER })
}
