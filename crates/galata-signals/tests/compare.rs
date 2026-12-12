//! `galata-signals-compare`, with stand-in calculators: what it runs, what it
//! refuses, and what it says when a writer does not run.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use galata_signals::rows::{self, Row};

fn row(horizon: &str, value: f64) -> Row {
    Row {
        signal: "varcov".into(),
        horizon: horizon.into(),
        measure: "covariance".into(),
        ticker_i: "BTC".into(),
        ticker_j: Some("BTC".into()),
        h: 1,
        value: Some(value),
        absent: None,
        n_eff: Some(30.5),
        asof_micros: 1_000,
        target_micros: 2_000,
        computed_micros: NOW_MICROS,
        fitted_through_micros: None,
        fit_from_micros: None,
        model: "ewma".into(),
        params: "{\"lam\": 0.94}".into(),
        fitted: false,
        after_gap: false,
        code: "stand-in".into(),
        run_id: "varcov-3000".into(),
    }
}

/// A scratch root: a tape folder and the marker.
fn scratch() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("tape")).unwrap();
    std::fs::write(dir.path().join("SCRATCH"), "a test\n").unwrap();
    std::fs::write(dir.path().join("signals.toml"), "").unwrap();
    dir
}

/// A stand-in calculator: copies `rows` to wherever `--out` names and ends
/// with `status`; it records that it ran, and with what.
fn stand_in(dir: &Path, name: &str, rows: Option<&[Row]>, status: u8) -> PathBuf {
    let source = dir.join(format!("{name}.rows.arrow"));
    if let Some(rows) = rows {
        rows::hand_off(rows, &source).unwrap();
    }
    let script = dir.join(format!("{name}.sh"));
    let copy = if rows.is_some() {
        format!("cp '{}' \"$out\"", source.display())
    } else {
        String::new()
    };
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho \"$@\" >> '{ran}'\nout=\nwhile [ $# -gt 0 ]; do [ \"$1\" = --out ] && out=$2; shift; done\n\
             mkdir -p \"$(dirname \"$out\")\"\n{copy}\necho '{name} spoke'\nexit {status}\n",
            ran = dir.join(format!("{name}.ran")).display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    script
}

fn compare(var: &Path, python: &Path, rust: &Path, extra: &[&str]) -> Output {
    compare_of("varcov", var, python, rust, extra)
}

fn compare_of(signal: &str, var: &Path, python: &Path, rust: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_galata-signals-compare"))
        .arg(signal)
        .arg("--var")
        .arg(var)
        .arg("--config")
        .arg(var.join("signals.toml"))
        .arg("--python")
        .arg(python)
        .arg("--rust")
        .arg(rust)
        .args(extra)
        .env_remove("GALATA_VAR")
        .output()
        .unwrap()
}

const NOW: [&str; 2] = ["--now", "2026-12-12T00:15:00Z"];
/// That instant, which both calculators stamp their rows with.
const NOW_MICROS: i64 = 1_797_034_500_000_000;

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn both_compute_once_at_the_one_instant() {
    let dir = scratch();
    let rows = [row("30m", 0.5)];
    let py = stand_in(dir.path(), "py", Some(&rows), 0);
    let rs = stand_in(dir.path(), "rs", Some(&rows), 0);
    let ran = compare(dir.path(), &py, &rs, &NOW);
    assert_eq!(ran.status.code(), Some(0), "{}", said(&ran));
    assert!(said(&ran).contains("the writers agree"), "{}", said(&ran));
    for name in ["py", "rs"] {
        let asked = std::fs::read_to_string(dir.path().join(format!("{name}.ran"))).unwrap();
        assert_eq!(asked.lines().count(), 1, "{name} ran once");
        assert!(asked.contains("varcov --var"), "{asked}");
        assert!(asked.contains("--now 2026-12-12T00:15:00Z"), "{asked}");
        assert!(asked.contains("/compare/"), "{asked}");
    }
}

#[test]
fn no_instant_is_a_bad_argument_and_nothing_runs() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", Some(&[row("30m", 0.5)]), 0);
    let ran = compare(dir.path(), &py, &py, &[]);
    assert_eq!(ran.status.code(), Some(2), "{}", said(&ran));
    assert!(said(&ran).contains("--now is required"), "{}", said(&ran));
    assert!(!dir.path().join("py.ran").exists());
}

#[test]
fn run_twice_the_report_is_the_same_and_the_tape_untouched() {
    let dir = scratch();
    let py = stand_in(
        dir.path(),
        "py",
        Some(&[row("30m", 0.5), row("1h", 2.0)]),
        0,
    );
    let rs = stand_in(dir.path(), "rs", Some(&[row("30m", 0.5)]), 0);
    let first = compare(
        dir.path(),
        &py,
        &rs,
        &[NOW[0], NOW[1], "--horizons", "30m,1d,1w"],
    );
    let second = compare(
        dir.path(),
        &py,
        &rs,
        &[NOW[0], NOW[1], "--horizons", "30m,1d,1w"],
    );
    assert_eq!(first.status.code(), Some(0), "{}", said(&first));
    assert_eq!(said(&first), said(&second));
    assert!(said(&first).contains("left out 1"), "{}", said(&first));
    assert!(said(&first).contains("horizons: 30m, 1d, 1w"));
    // Nothing was committed: the tape holds no signals, and nothing else.
    assert_eq!(
        std::fs::read_dir(dir.path().join("tape")).unwrap().count(),
        0
    );
}

#[test]
fn one_has_nothing_to_do() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", Some(&[row("30m", 0.5)]), 0);
    let rs = stand_in(dir.path(), "rs", None, 3);
    let ran = compare(dir.path(), &py, &rs, &NOW);
    assert_eq!(ran.status.code(), Some(1), "{}", said(&ran));
    assert!(
        said(&ran).contains("rust had nothing to do and python wrote 1 rows"),
        "{}",
        said(&ran)
    );
    assert!(!said(&ran).contains("agree"));
}

#[test]
fn both_have_nothing_to_do() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", None, 3);
    let rs = stand_in(dir.path(), "rs", None, 3);
    let ran = compare(dir.path(), &py, &rs, &NOW);
    assert_eq!(ran.status.code(), Some(3), "{}", said(&ran));
    assert!(said(&ran).contains("no rows compared"), "{}", said(&ran));
}

#[test]
fn a_writer_that_fails_is_not_an_agreement() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", None, 1);
    let rs = stand_in(dir.path(), "rs", Some(&[row("30m", 0.5)]), 0);
    let ran = compare(dir.path(), &py, &rs, &NOW);
    assert_eq!(ran.status.code(), Some(1), "{}", said(&ran));
    assert!(
        said(&ran).contains("python ended with status 1: py spoke"),
        "{}",
        said(&ran)
    );
    assert!(said(&ran).contains("a writer did not run"));
    assert!(!said(&ran).contains("agree"));
}

#[test]
fn a_difference_is_reported_with_its_key_and_both_values() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", Some(&[row("30m", 0.5)]), 0);
    let rs = stand_in(dir.path(), "rs", Some(&[row("30m", 0.75)]), 0);
    let ran = compare(dir.path(), &py, &rs, &NOW);
    assert_eq!(ran.status.code(), Some(1), "{}", said(&ran));
    assert!(
        said(&ran).contains(
            "differs: varcov 30m covariance BTC/BTC h=1 asof=1000 — value: python 0.5, rust 0.75"
        ),
        "{}",
        said(&ran)
    );
    // A wider tolerance, stated, lets it through.
    let ran = compare(
        dir.path(),
        &py,
        &rs,
        &[NOW[0], NOW[1], "--tolerance", "0.5"],
    );
    assert_eq!(ran.status.code(), Some(0), "{}", said(&ran));
    assert!(
        said(&ran).contains("tolerance: 5e-1 relative"),
        "{}",
        said(&ran)
    );
}

fn refused(dir: &Path, extra: &[&str]) -> String {
    let py = stand_in(dir, "py", Some(&[row("30m", 0.5)]), 0);
    let mut args = NOW.to_vec();
    args.extend(extra);
    let ran = compare(dir, &py, &py, &args);
    assert_eq!(ran.status.code(), Some(2), "{}", said(&ran));
    assert!(!dir.join("py.ran").exists(), "nothing runs on a refusal");
    assert!(
        !dir.join("compare").exists(),
        "nothing is written on a refusal"
    );
    said(&ran)
}

#[test]
fn a_root_without_the_marker_is_refused() {
    let dir = scratch();
    std::fs::remove_file(dir.path().join("SCRATCH")).unwrap();
    assert!(refused(dir.path(), &[]).contains("holds no SCRATCH marker"));
}

#[test]
fn the_record_is_refused_even_with_a_marker() {
    let dir = scratch();
    let said = refused(dir.path(), &["--record", dir.path().to_str().unwrap()]);
    assert!(said.contains("is the record"), "{said}");
    assert!(said.contains(&dir.path().display().to_string()), "{said}");
}

#[test]
fn the_record_named_by_the_environment_is_refused() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", Some(&[row("30m", 0.5)]), 0);
    let ran = Command::new(env!("CARGO_BIN_EXE_galata-signals-compare"))
        .args(["varcov", "--var"])
        .arg(dir.path())
        .arg("--config")
        .arg(dir.path().join("signals.toml"))
        .arg("--python")
        .arg(&py)
        .arg("--rust")
        .arg(&py)
        .args(NOW)
        .env("GALATA_VAR", dir.path())
        .output()
        .unwrap();
    assert_eq!(ran.status.code(), Some(2), "{}", said(&ran));
    assert!(said(&ran).contains("is the record"), "{}", said(&ran));
    assert!(!dir.path().join("py.ran").exists());
}

#[test]
fn a_tape_a_writer_holds_is_refused() {
    let dir = scratch();
    let _writer = galata_segments::hold(&dir.path().join("tape")).unwrap();
    assert!(refused(dir.path(), &[]).contains("a writer holds"));
}

#[test]
fn a_hand_off_left_by_another_run_is_not_this_runs() {
    // A calculator that ends well without writing leaves whatever was there:
    // told apart by the instant its rows carry, so nothing need be deleted.
    let dir = scratch();
    let mut stale = row("30m", 0.5);
    stale.computed_micros -= 1_800_000_000;
    let py = stand_in(dir.path(), "py", Some(&[stale]), 0);
    let rs = stand_in(dir.path(), "rs", Some(&[row("30m", 0.5)]), 0);
    let ran = compare(dir.path(), &py, &rs, &NOW);
    assert_eq!(ran.status.code(), Some(1), "{}", said(&ran));
    assert!(
        said(&ran).contains("rows of another instant"),
        "{}",
        said(&ran)
    );
    assert!(!said(&ran).contains("agree"));
}

#[test]
fn a_named_period_is_given_to_both_as_a_redo() {
    let dir = scratch();
    let rows = [row("30m", 0.5)];
    let py = stand_in(dir.path(), "py", Some(&rows), 0);
    let rs = stand_in(dir.path(), "rs", Some(&rows), 0);
    let args = [NOW[0], NOW[1], "--asof", "2026-12-11T21:00:00Z"];
    let ran = compare_of("macro", dir.path(), &py, &rs, &args);
    assert_eq!(ran.status.code(), Some(0), "{}", said(&ran));
    for name in ["py", "rs"] {
        let given = std::fs::read_to_string(dir.path().join(format!("{name}.ran"))).unwrap();
        assert!(
            given.contains("--asof 2026-12-11T21:00:00Z --redo"),
            "{name}: {given}"
        );
    }
}

#[test]
fn a_signal_that_follows_its_bars_takes_no_period() {
    let dir = scratch();
    let rows = [row("30m", 0.5)];
    let py = stand_in(dir.path(), "py", Some(&rows), 0);
    for signal in ["varcov", "jumps"] {
        let args = [NOW[0], NOW[1], "--asof", "2026-12-11T21:00:00Z"];
        let ran = compare_of(signal, dir.path(), &py, &py, &args);
        assert_eq!(ran.status.code(), Some(2), "{}", said(&ran));
        assert!(said(&ran).contains("takes no --asof"), "{}", said(&ran));
    }
    assert!(!dir.path().join("py.ran").exists(), "nothing was run");
}

#[test]
fn a_floor_is_stated_and_bounded() {
    let dir = scratch();
    let (mut p, mut r) = (row("30m", 1e-17), row("30m", -1e-17));
    p.n_eff = None;
    r.n_eff = None;
    let py = stand_in(dir.path(), "py", Some(&[p]), 0);
    let rs = stand_in(dir.path(), "rs", Some(&[r]), 0);
    let ran = compare(dir.path(), &py, &rs, &NOW);
    assert_eq!(ran.status.code(), Some(1), "{}", said(&ran));
    let ran = compare(dir.path(), &py, &rs, &[NOW[0], NOW[1], "--floor", "1e-12"]);
    assert_eq!(ran.status.code(), Some(0), "{}", said(&ran));
    assert!(
        said(&ran).contains("floor: 1e-12 absolute; pairs that agreed only by it: 1"),
        "{}",
        said(&ran)
    );
    let ran = compare(dir.path(), &py, &rs, &[NOW[0], NOW[1], "--floor", "1e-6"]);
    assert_eq!(ran.status.code(), Some(2), "{}", said(&ran));
}

/// `scripts/compare-signal-span.sh` over period ends, on stand-ins.
fn span(dir: &Path, python: &Path, rust: &Path, ends: &[&str]) -> Output {
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/compare-signal-span.sh");
    Command::new(script)
        .arg("macro")
        .arg("--var")
        .arg(dir)
        .arg("--config")
        .arg(dir.join("signals.toml"))
        .args(NOW)
        .arg("--python")
        .arg(python)
        .arg("--rust")
        .arg(rust)
        .arg("--compare")
        .arg(env!("CARGO_BIN_EXE_galata-signals-compare"))
        .arg("--")
        .args(ends)
        .env_remove("GALATA_VAR")
        .output()
        .unwrap()
}

#[test]
fn a_span_prints_a_line_per_period_and_a_total() {
    let dir = scratch();
    let rows = [row("30m", 0.5)];
    let py = stand_in(dir.path(), "py", Some(&rows), 0);
    let rs = stand_in(dir.path(), "rs", Some(&rows), 0);
    let ran = span(
        dir.path(),
        &py,
        &rs,
        &["2026-12-11T18:00:00Z", "2026-12-11T21:00:00Z"],
    );
    let text = said(&ran);
    assert_eq!(ran.status.code(), Some(0), "{text}");
    assert!(
        text.contains("2026-12-11T18:00:00Z  agree  rows 1  largest 0e0  by floor 0"),
        "{text}"
    );
    assert!(
        text.contains("2026-12-11T21:00:00Z  agree  rows 1"),
        "{text}"
    );
    assert!(
        text.contains("total: 2 period(s): 2 agreed, 0 differed, 0 with nothing; rows matched 2"),
        "{text}"
    );
    let given = std::fs::read_to_string(dir.path().join("rs.ran")).unwrap();
    assert!(
        given.contains("--asof 2026-12-11T18:00:00Z --redo"),
        "{given}"
    );
    assert!(
        given.contains("--asof 2026-12-11T21:00:00Z --redo"),
        "{given}"
    );
    assert!(
        dir.path()
            .join("compare/span/macro-2026-12-11T18_00_00Z.txt")
            .exists()
    );
}

#[test]
fn a_span_with_a_period_that_differs_ends_non_zero() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", Some(&[row("30m", 0.5)]), 0);
    let rs = stand_in(dir.path(), "rs", Some(&[row("30m", 0.6)]), 0);
    let ran = span(dir.path(), &py, &rs, &["2026-12-11T18:00:00Z"]);
    let text = said(&ran);
    assert_eq!(ran.status.code(), Some(1), "{text}");
    assert!(text.contains("2026-12-11T18:00:00Z  differ"), "{text}");
    assert!(text.contains("the writers differ"), "{text}");
}

#[test]
fn a_span_where_nothing_had_rows_is_not_agreement() {
    let dir = scratch();
    let py = stand_in(dir.path(), "py", None, 3);
    let ran = span(dir.path(), &py, &py, &["2026-12-11T18:00:00Z"]);
    let text = said(&ran);
    assert_eq!(ran.status.code(), Some(3), "{text}");
    assert!(text.contains("nothing agreed"), "{text}");
}
