//! **The readers on a copy of the recorded tape**, held to galata-research
//! over whole days with no tolerance. Not run with the tests: it needs a
//! scratch root and galata-research's reads of it.
//!
//! ```text
//!   scripts/make-scratch-root.sh target/recorded --record var --from 2026-12-10 --to 2026-12-10 \\
//!       --kinds quotes,funding,marks --whole trades
//!   (cd py/signals && uv run python tests/write_reader_fixture.py \\
//!       --var ../../target/recorded --out ../../target/recorded/expected \\
//!       --day 2026-12-10 --trades-day 2026-11-18)
//!   cargo test --release -p galata-signals --test recorded -- --ignored --nocapture
//! ```
//!
//! The root is `target/recorded`, and the days read are the ones the Python
//! script wrote beside its reads (`expected/DAYS`): nothing is taken from the
//! environment.
//!
//! What it finds is recorded in `design/measured.md`.

mod common;

use std::path::PathBuf;
use std::time::Instant;

use common::*;
use galata_signals::{funding, marks, quotes, trades};

const DAY: i64 = 86_400_000_000;

fn micros(day: &str) -> i64 {
    let date: jiff::civil::Date = day.trim().parse().unwrap();
    date.to_zoned(jiff::tz::TimeZone::UTC)
        .unwrap()
        .timestamp()
        .as_microsecond()
}

#[test]
#[ignore = "needs a scratch root: see this file's header"]
fn the_readers_agree_with_galata_research_on_a_recorded_day() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/recorded");
    assert!(
        root.join("SCRATCH").is_file(),
        "{} is not a scratch root",
        root.display()
    );
    let (tape, want) = (root.join("tape"), root.join("expected"));
    // "day <YYYY-MM-DD>" and "trades <YYYY-MM-DD>", as the Python script read them.
    let days = std::fs::read_to_string(want.join("DAYS"))
        .expect("expected/DAYS: run the Python script first");
    let of = |name: &str| {
        let line = days
            .lines()
            .find(|l| l.starts_with(name))
            .unwrap_or_else(|| panic!("DAYS names no {name}"));
        micros(&line[name.len()..])
    };
    let (lo, t_lo) = (of("day "), of("trades "));
    let said = |name: &str, rows: usize, began: Instant| {
        println!(
            "{name}: {rows} rows equal, read in {:.1} s",
            began.elapsed().as_secs_f64()
        );
    };

    let began = Instant::now();
    let got = trades::trades(&tape, None, t_lo, t_lo + DAY).unwrap();
    same_trades(&got, &expected_in(&want, "trades"));
    said("trades", got.len(), began);

    let began = Instant::now();
    let got = quotes::quotes(&tape, None, lo, lo + DAY).unwrap();
    same_quotes(&got, &expected_in(&want, "quotes"));
    said("quotes", got.len(), began);

    let began = Instant::now();
    let got = funding::settled(&tape, None, lo, lo + DAY).unwrap();
    same_settled(&got, &expected_in(&want, "funding"));
    said("funding", got.ts.len(), began);

    for (name, collapse) in [("funding_live", false), ("funding_live_collapsed", true)] {
        let began = Instant::now();
        let got = funding::live(&tape, None, lo, lo + DAY, collapse).unwrap();
        same_live(&got, &expected_in(&want, name));
        said(name, got.recv.len(), began);
    }
    for (name, collapse) in [("marks", false), ("marks_collapsed", true)] {
        let began = Instant::now();
        let got = marks::marks(&tape, None, lo, lo + DAY, collapse).unwrap();
        same_marks(&got, &expected_in(&want, name));
        said(name, got.len(), began);
    }
}
