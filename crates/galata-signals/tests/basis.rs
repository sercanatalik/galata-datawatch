//! `galata-quant-signals basis`: the first Rust z is taken against the
//! hours `py/signals` stored. The tape is the history, whichever writer
//! wrote each row.

use std::path::Path;
use std::process::Command;
use std::str::FromStr;

use galata_datawatch::tape::{Row, Tape};
use galata_signals::calc::{J, Run, Sheet};
use galata_signals::{rows, store};
use galata_wire::{Envelope, Event, Mark, Num, Ticker, Venue};

const HOUR: i64 = 3_600_000_000;
/// 2026-12-02 12:00 UTC, a Wednesday.
const T0: i64 = 1_796_212_800_000_000;
const ASOF: i64 = T0 + 2 * HOUR;

const CONFIG: &str = "[carry]\nbaseline = { main = 0.0000125 }\n";

/// BTC's marks every 20 s from `T0` to five minutes past `ASOF`: a premium
/// of 3 bps throughout.
fn marks(root: &Path) {
    let mut tape = Tape::open(root);
    let num = |text: &str| Some(Num::from_str(text).unwrap());
    let mut seq = 0u64;
    let mut recv = T0;
    while recv <= ASOF + HOUR / 12 {
        seq += 1;
        tape.take(Row {
            stream_seq: seq,
            source_recv_micros: recv,
            envelope: Envelope::new(
                Venue::new("hyperliquid").unwrap(),
                Ticker::new("BTC").unwrap(),
                None,
                recv,
                Event::Mark(Mark {
                    mark: num("100030"),
                    index: None,
                    oracle: num("100000"),
                    open_interest: num("10"),
                    mid: num("100030"),
                    premium: num("0.0003"),
                }),
            )
            .stamped(seq),
        });
        recv += 20_000_000;
    }
    tape.commit().unwrap();
}

/// One writer's stored premiums for the hours ending `first..=last` hours
/// before `ASOF`: 1 bp on even hours, 2 on odd.
fn stored_by(tape: &Path, code: &str, first: i64, last: i64) {
    let computed = ASOF - last * HOUR + 60_000_000;
    let run = Run {
        signal: "basis",
        computed_micros: computed,
        code: code.to_string(),
        asof: None,
        redo: false,
    };
    let mut all = Vec::new();
    for back in (last..=first).rev() {
        let mut sheet = Sheet::new(
            &run,
            "1h",
            "BTC",
            ASOF - back * HOUR,
            "time-weighted-marks",
            &J::Map(vec![]),
        );
        let bps = if back % 2 == 0 { 1.0 } else { 2.0 };
        sheet.put("premium_twa_bps", Some(bps), None, None);
        all.append(&mut sheet.rows);
    }
    let written = store::commit_period(
        tape,
        &store::Commit {
            signal: "basis",
            horizon: "1h",
            computed_micros: computed,
            run_id: &run.run_id(),
            code,
            redo: false,
        },
        all,
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    assert!(matches!(written, store::Committed::Written { .. }));
}

#[test]
fn a_z_is_taken_against_history_two_writers_stored() {
    let var = tempfile::tempdir().unwrap();
    let tape = var.path().join("tape");
    marks(&tape);
    // Forty hours from the Python calculator, then forty from this one.
    stored_by(&tape, "py-signals 187c56b", 80, 41);
    stored_by(&tape, "galata-signals test", 40, 1);
    std::fs::write(var.path().join("signals.toml"), CONFIG).unwrap();
    let out = var.path().join("basis.arrow");
    let output = Command::new(env!("CARGO_BIN_EXE_galata-quant-signals"))
        .arg("basis")
        .arg("--var")
        .arg(var.path())
        .arg("--config")
        .arg(var.path().join("signals.toml"))
        .args([
            "--now",
            "2026-12-02T14:10:00Z",
            "--asof",
            "2026-12-02T14:00:00Z",
            "--redo",
        ])
        .arg("--out")
        .arg(&out)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let found = rows::read_hand_off(&out).unwrap();
    let of = |measure: &str| found.iter().find(|r| r.measure == measure).unwrap();
    let twa = of("premium_twa_bps").value.unwrap();
    assert!((twa - 3.0).abs() < 1e-9, "{twa}");
    // Median 1.5 and MAD 0.5 over all eighty hours, both writers' alike.
    let z = of("premium_z_30d");
    assert_eq!(z.n_eff, Some(80.0));
    let expected = (3.0 - 1.5) / (1.4826 * 0.5);
    assert!((z.value.unwrap() - expected).abs() < 1e-9, "{:?}", z.value);
}
