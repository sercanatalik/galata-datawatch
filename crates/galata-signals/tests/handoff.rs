//! The Rust calculator's hand-off (`--out`): written, nothing committed, and
//! a file `galata-signals-commit`'s own check accepts.

use std::path::Path;
use std::process::Command;
use std::str::FromStr;

use galata_datawatch::signals;
use galata_datawatch::tape::{Row, Tape};
use galata_signals::{rows, store};
use galata_wire::{Candle, Envelope, Event, Num, Ticker, Venue};

const DAY: i64 = 86_400_000_000;
/// 2026-01-05.
const T0: i64 = 20_458 * DAY;
const DAYS: i64 = 60;

/// Sixty daily candles for two instruments, each received at its close.
fn a_tape(root: &Path) {
    let mut tape = Tape::open(root);
    for (k, ticker) in ["BTC", "ETH"].iter().enumerate() {
        let mut price = 100.0 + k as f64;
        for d in 0..DAYS {
            let shock = (((d * 7919 + k as i64 * 104_729) % 2001) as f64 - 1000.0) / 50_000.0;
            price *= 1.0 + shock;
            let px = Num::from_str(&format!("{price:.6}")).unwrap();
            let (at, recv) = (T0 + d * DAY, T0 + (d + 1) * DAY + 1_000_000);
            let seq = (k as u64) * 1_000 + d as u64 + 1;
            tape.take(Row {
                stream_seq: seq,
                source_recv_micros: recv,
                envelope: Envelope::new(
                    Venue::new("hyperliquid").unwrap(),
                    Ticker::new(*ticker).unwrap(),
                    Some(at),
                    recv,
                    Event::Candle(Candle {
                        interval: "1d".into(),
                        open: px,
                        high: px,
                        low: px,
                        close: px,
                        volume: Num::from_str("1.5").unwrap(),
                        trade_count: Some(3),
                        is_final: true,
                    }),
                )
                .stamped(seq),
            });
        }
    }
    tape.commit().unwrap();
}

fn calculator(var: &Path, extra: &[&str]) -> std::process::Output {
    let config = var.join("signals.toml");
    std::fs::write(
        &config,
        "[varcov.1d]\nbars = \"1d\"\ncorr = \"ewma\"\nlam = 0.94\n",
    )
    .unwrap();
    Command::new(env!("CARGO_BIN_EXE_galata-quant-signals"))
        .args(["varcov", "--var"])
        .arg(var)
        .arg("--config")
        .arg(&config)
        .args(["--now", "2026-03-06T00:15:00Z"])
        .args(extra)
        .output()
        .unwrap()
}

fn said(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn a_hand_off_commits_nothing() {
    let var = tempfile::tempdir().unwrap();
    let tape = var.path().join("tape");
    a_tape(&tape);
    let out = var.path().join("compare/rust.arrow");

    let ran = calculator(var.path(), &["--out", out.to_str().unwrap()]);
    assert_eq!(ran.status.code(), Some(0), "{}", said(&ran));
    assert!(said(&ran).contains("committed nothing"), "{}", said(&ran));
    let handed = rows::read_hand_off(&out).unwrap();
    assert!(!handed.is_empty());
    // One run of `varcov` writes the covariance and what is derived from it
    // (beta, absorption, surprise, turbulence), each under its own signal.
    assert!(handed.iter().all(|r| r.horizon == "1d"));
    assert!(handed.iter().any(|r| r.signal == "varcov"));
    assert!(handed.iter().any(|r| r.signal == "beta"));
    // The tape's signals are untouched: there is no such dataset yet.
    assert!(!tape.join("kind=signals").exists());

    // So the same run can be made again, and writes the same rows.
    let again = calculator(var.path(), &["--out", out.to_str().unwrap()]);
    assert_eq!(again.status.code(), Some(0), "{}", said(&again));
    assert_eq!(rows::read_hand_off(&out).unwrap(), handed);
    assert!(!tape.join("kind=signals").exists());
}

#[test]
fn the_hand_off_is_one_the_commit_accepts() {
    let var = tempfile::tempdir().unwrap();
    let tape = var.path().join("tape");
    a_tape(&tape);
    let out = var.path().join("rust.arrow");
    let ran = calculator(var.path(), &["--out", out.to_str().unwrap()]);
    assert_eq!(ran.status.code(), Some(0), "{}", said(&ran));
    let handed = rows::read_hand_off(&out).unwrap();

    // `galata-signals-commit` is this function and a configuration check.
    let committed = signals::commit(&tape, &out).unwrap();
    assert!(!committed.segments.is_empty());
    assert!(!out.exists(), "a committed hand-off is removed");
    let names: std::collections::BTreeSet<&str> =
        handed.iter().map(|r| r.signal.as_str()).collect();
    let mut stored: Vec<rows::Row> = names
        .iter()
        .flat_map(|name| store::signal_rows(&tape, name, T0, T0 + 400 * DAY).unwrap())
        .collect();
    let mut handed = handed.clone();
    let key = |r: &rows::Row| {
        (
            r.signal.clone(),
            r.measure.clone(),
            r.ticker_i.clone(),
            r.ticker_j.clone(),
        )
    };
    stored.sort_by_key(key);
    handed.sort_by_key(key);
    assert_eq!(stored, handed);
}

#[test]
fn without_out_the_calculator_commits_as_before() {
    let var = tempfile::tempdir().unwrap();
    let tape = var.path().join("tape");
    a_tape(&tape);
    let ran = calculator(var.path(), &[]);
    assert_eq!(ran.status.code(), Some(0), "{}", said(&ran));
    assert!(said(&ran).contains("committed"), "{}", said(&ran));
    assert!(
        !store::signal_rows(&tape, "varcov", T0, T0 + 400 * DAY)
            .unwrap()
            .is_empty()
    );
    // The cursor moved: the same run again has nothing to do.
    assert_eq!(calculator(var.path(), &[]).status.code(), Some(3));
}
