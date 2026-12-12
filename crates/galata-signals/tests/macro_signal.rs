//! `galata-quant-signals macro`: a period named with `--asof`, a stored
//! period computed only on `--redo`, and the refusals, on a tape of oracle
//! prints.

use std::path::Path;
use std::process::{Command, Output};
use std::str::FromStr;

use galata_datawatch::tape::{Row, Tape};
use galata_signals::store;
use galata_wire::{Envelope, Event, Mark, Num, Ticker, Venue};

const HOUR: i64 = 3_600_000_000;
/// 2026-12-05 00:00 UTC.
const T0: i64 = 1_796_428_800_000_000;

const CONFIG: &str = "[macro.3h]\nblend = { r24 = 0.7, r3 = 0.3 }\nthreshold_3h_ratio = 0.35\nstale_minutes = 15\n\
    [macro.3h.classes.crypto]\nthreshold = 0.01\nmarkets = [{ ticker = \"BTC\" }, { ticker = \"ETH\" }]\n\
    [macro.3h.classes.gold]\nthreshold = 0.01\nmarkets = [{ ticker = \"GOLD\", dex = \"xyz\" }]\n";

/// Oracle prints every five minutes over 34 hours from `T0`: BTC falling 4%
/// a day, ETH flat, GOLD printing only from hour 30.
fn a_tape(root: &Path) {
    let mut tape = Tape::open(root);
    let mut seq = 0u64;
    for step in 0..=(34 * 12) {
        let recv = T0 + step * HOUR / 12;
        let hours = step as f64 / 12.0;
        let btc = 100_000.0 * (-0.04 * hours / 24.0).exp();
        for (ticker, oracle) in [
            ("BTC", Some(btc)),
            ("ETH", Some(3_000.0)),
            ("GOLD", (hours >= 30.0).then_some(2_500.0)),
        ] {
            let Some(oracle) = oracle else { continue };
            seq += 1;
            let px = Num::from_str(&format!("{oracle:.4}")).unwrap();
            tape.take(Row {
                stream_seq: seq,
                source_recv_micros: recv,
                envelope: Envelope::new(
                    Venue::new("hyperliquid").unwrap(),
                    Ticker::new(ticker).unwrap(),
                    None,
                    recv,
                    Event::Mark(Mark {
                        mark: Some(px),
                        index: None,
                        oracle: Some(px),
                        open_interest: None,
                        mid: Some(px),
                        premium: None,
                    }),
                )
                .stamped(seq),
            });
        }
    }
    tape.commit().unwrap();
}

fn var() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    a_tape(&dir.path().join("tape"));
    std::fs::write(dir.path().join("signals.toml"), CONFIG).unwrap();
    dir
}

fn calculator(var: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_galata-quant-signals"))
        .arg("macro")
        .arg("--var")
        .arg(var)
        .arg("--config")
        .arg(var.join("signals.toml"))
        .args(extra)
        .output()
        .unwrap()
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn stored(var: &Path) -> Vec<store::Stored> {
    store::history(
        &var.join("tape"),
        "macro",
        &["r3", "r24", "score", "state"],
        0,
        i64::MAX,
    )
    .unwrap()
}

#[test]
fn the_latest_whole_period_is_written_once() {
    let dir = var();
    // The tape reaches hour 34: the latest whole period ends at hour 33,
    // and the one that would end at hour 36 is not whole, so is not computed.
    let first = calculator(dir.path(), &["--now", "2026-12-06T10:05:00Z"]);
    assert_eq!(first.status.code(), Some(0), "{}", said(&first));
    assert!(
        said(&first).contains("macro: crypto -1, gold absent at 2026-12-06 09:00"),
        "{}",
        said(&first)
    );
    let rows = stored(dir.path());
    assert_eq!(rows.len(), 8);
    assert!(rows.iter().all(|r| r.asof == T0 + 33 * HOUR));
    let value = |ticker: &str, measure: &str| {
        rows.iter()
            .find(|r| r.ticker == ticker && r.measure == measure)
            .unwrap()
            .value
    };
    assert!((value("crypto", "r24").unwrap() + 0.02).abs() < 1e-8);
    assert_eq!(value("crypto", "state"), Some(-1.0));
    // GOLD printed at the asof and three hours before, not a day before.
    assert_eq!(value("gold", "r3"), Some(0.0));
    assert_eq!(value("gold", "r24"), None);
    assert_eq!(value("gold", "state"), None);

    let second = calculator(dir.path(), &["--now", "2026-12-06T10:15:00Z"]);
    assert_eq!(second.status.code(), Some(3), "{}", said(&second));
    assert!(
        said(&second).contains("macro: nothing new since 2026-12-06 09:00"),
        "{}",
        said(&second)
    );
    assert_eq!(stored(dir.path()).len(), 8);
}

#[test]
fn a_named_period_is_computed_and_a_stored_one_only_on_a_redo() {
    let dir = var();
    let named = [
        "--now",
        "2026-12-06T10:05:00Z",
        "--asof",
        "2026-12-06T06:00:00Z",
    ];
    let first = calculator(dir.path(), &named);
    assert_eq!(first.status.code(), Some(0), "{}", said(&first));
    assert!(stored(dir.path()).iter().all(|r| r.asof == T0 + 30 * HOUR));

    let again = calculator(
        dir.path(),
        &[
            "--now",
            "2026-12-06T10:06:00Z",
            "--asof",
            "2026-12-06T06:00:00Z",
        ],
    );
    assert_eq!(again.status.code(), Some(3), "{}", said(&again));

    let redo = calculator(
        dir.path(),
        &[
            "--now",
            "2026-12-06T10:07:00Z",
            "--asof",
            "2026-12-06T06:00:00Z",
            "--redo",
        ],
    );
    assert_eq!(redo.status.code(), Some(0), "{}", said(&redo));
    // The redo is beside what it repairs: readers take the newest
    // computation, and the earlier rows remain.
    assert_eq!(stored(dir.path()).len(), 8);
    let every = store::signal_rows(&dir.path().join("tape"), "macro", 0, i64::MAX).unwrap();
    assert_eq!(every.len(), 16);
    let mut computed: Vec<i64> = every.iter().map(|r| r.computed_micros).collect();
    computed.sort_unstable();
    computed.dedup();
    assert_eq!(computed.len(), 2, "two computed times: {computed:?}");
}

#[test]
fn the_refusals_of_a_named_period() {
    let dir = var();
    let now = ["--now", "2026-12-06T10:05:00Z"];
    let run = |extra: &[&str]| calculator(dir.path(), &[&now[..], extra].concat());
    let off = run(&["--asof", "2026-12-06T07:00:00Z"]);
    assert_eq!(off.status.code(), Some(2), "{}", said(&off));
    assert!(
        said(&off).contains("not the end of a 180-minute period"),
        "{}",
        said(&off)
    );
    let ahead = run(&["--asof", "2026-12-06T12:00:00Z"]);
    assert_eq!(ahead.status.code(), Some(2), "{}", said(&ahead));
    assert!(said(&ahead).contains("holds whole"), "{}", said(&ahead));
    let redo = run(&["--redo"]);
    assert_eq!(redo.status.code(), Some(2), "{}", said(&redo));
    assert!(said(&redo).contains("--redo repairs one period: name it with --asof"));
    let zone = run(&["--asof", "2026-12-06T06:00:00"]);
    assert_eq!(zone.status.code(), Some(2), "{}", said(&zone));
    assert!(stored(dir.path()).is_empty());
}

#[test]
fn a_declaration_that_cannot_be_computed_is_refused_before_the_tape_is_read() {
    let dir = var();
    std::fs::write(
        dir.path().join("signals.toml"),
        "[macro.3h]\nblend = { r24 = 0.7, r3 = 0.2 }\n",
    )
    .unwrap();
    let ran = calculator(dir.path(), &["--now", "2026-12-06T10:05:00Z"]);
    assert_eq!(ran.status.code(), Some(2), "{}", said(&ran));
    assert!(
        said(&ran).contains("macro.3h.blend must sum to one"),
        "{}",
        said(&ran)
    );
}

#[test]
fn a_signal_that_follows_its_bars_takes_no_named_period() {
    let dir = var();
    for signal in ["varcov", "jumps"] {
        let ran = Command::new(env!("CARGO_BIN_EXE_galata-quant-signals"))
            .args([signal, "--var"])
            .arg(dir.path())
            .arg("--config")
            .arg(dir.path().join("signals.toml"))
            .args(["--asof", "2026-12-06T06:00:00Z"])
            .output()
            .unwrap();
        assert_eq!(ran.status.code(), Some(2), "{}", said(&ran));
        assert!(said(&ran).contains(&format!(
            "{signal} follows its bars' closes and takes no --asof"
        )));
    }
}
