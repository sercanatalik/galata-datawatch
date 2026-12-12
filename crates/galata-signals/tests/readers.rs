//! The `signal-tape-reads` scenarios, on the fixture tape.
//!
//! `tests/fixture/expected/*.arrow` is what galata-research read from the
//! same tape (`py/signals/tests/write_reader_fixture.py`). Each reader here
//! is held to it **with no tolerance**: every double is compared by its bits.

mod common;

use std::path::{Path, PathBuf};

use arrow::record_batch::RecordBatch;
use common::*;
use galata_signals::{frontier, funding, marks, quotes, store, trades};

/// What galata-research read from the fixture, as one batch.
fn expected(name: &str) -> RecordBatch {
    expected_in(&fixture().join("expected"), name)
}

const DAY: i64 = 86_400_000_000;
const HOUR: i64 = 3_600_000_000;
const SECOND: i64 = 1_000_000;
const MILLI: i64 = 1_000;
/// 2026-01-05.
const D1: i64 = 20_458 * DAY;
const D3: i64 = D1 + 2 * DAY;

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixture")
}

fn tape() -> PathBuf {
    fixture().join("tape")
}

#[test]
fn trades_are_the_rows_galata_research_reads() {
    let got = trades::trades(&tape(), None, D1, D3).unwrap();
    assert_eq!(got.len(), 9);
    same_trades(&got, &expected("trades"));
}

#[test]
fn a_replayed_execution_is_one_row_at_its_first_receipt() {
    let got = trades::trades(&tape(), None, D1, D3).unwrap();
    let a1: Vec<usize> = (0..got.len())
        .filter(|i| got.trade_id[*i].as_deref() == Some("a1"))
        .collect();
    assert_eq!(a1.len(), 1);
    // Received at +1 s, and again at +41 s.
    assert_eq!(got.recv[a1[0]], D1 + 10 * HOUR + SECOND);
}

#[test]
fn trades_sharing_a_millisecond_keep_their_order_in_the_message() {
    let got = trades::trades(&tape(), None, D1, D3).unwrap();
    let at = D1 + 10 * HOUR + MILLI;
    let ids: Vec<&str> = (0..got.len())
        .filter(|i| got.ts[*i] == at)
        .map(|i| got.trade_id[i].as_deref().unwrap())
        .collect();
    assert_eq!(ids, ["a3", "a1", "a2"]);
}

#[test]
fn a_row_at_the_windows_end_is_left_out() {
    let btc = ["BTC".to_string()];
    let lo = D1 + 10 * HOUR;
    let got = trades::trades(&tape(), Some(&btc), lo, lo + HOUR).unwrap();
    let ids: Vec<&str> = got.trade_id.iter().map(|t| t.as_deref().unwrap()).collect();
    // b10 is stamped 11:00:00.000 exactly.
    assert_eq!(ids, ["a3", "a1", "a2", "b9"]);
    same_trades(&got, &expected("trades_btc_hour"));
}

#[test]
fn only_the_named_instruments() {
    let btc = ["BTC".to_string()];
    let got = quotes::quotes(&tape(), Some(&btc), D1, D3).unwrap();
    assert_eq!(got.len(), 3);
    assert!(got.ticker.iter().all(|t| &**t == "BTC"));
}

#[test]
fn the_tape_holds_no_such_dataset() {
    let empty = tempfile::tempdir().unwrap();
    let refusal = quotes::quotes(empty.path(), None, D1, D3).unwrap_err();
    assert!(refusal.contains("holds no quotes"), "{refusal}");
    assert!(
        refusal.contains(&empty.path().display().to_string()),
        "{refusal}"
    );
}

#[test]
fn quotes_are_the_rows_galata_research_reads() {
    let got = quotes::quotes(&tape(), None, D1, D3).unwrap();
    same_quotes(&got, &expected("quotes"));
}

#[test]
fn two_quotes_in_one_millisecond_are_both_returned_in_message_order() {
    let got = quotes::quotes(&tape(), None, D1, D3).unwrap();
    let at = D1 + 10 * HOUR + 5 * MILLI;
    let bids: Vec<f64> = (0..got.len())
        .filter(|i| got.ts[*i] == at)
        .map(|i| got.bid_px[i].unwrap())
        .collect();
    assert_eq!(bids, [100.0, 100.5]);
}

#[test]
fn a_venue_that_states_no_spread_has_none() {
    let got = quotes::quotes(&tape(), None, D1, D3).unwrap();
    assert!(got.bid_spread.iter().all(Option::is_none));
    assert!(got.ask_spread.iter().all(Option::is_none));
}

#[test]
fn settled_funding_is_the_rows_galata_research_reads() {
    let got = funding::settled(&tape(), None, D1, D3).unwrap();
    same_settled(&got, &expected("funding"));
}

#[test]
fn a_settlement_fetched_twice_is_one_row_at_its_first_receipt() {
    let btc = ["BTC".to_string()];
    let got = funding::settled(&tape(), Some(&btc), D1, D1 + DAY).unwrap();
    assert_eq!(got.ts, [D1 + 8 * HOUR]);
    // Received at 08:00:01, and again at 09:00.
    assert_eq!(got.recv, [D1 + 8 * HOUR + SECOND]);
}

#[test]
fn a_tape_without_the_premium_still_gives_its_rates() {
    // Day one's funding segments have no premium column.
    let got = funding::settled(&tape(), None, D1, D1 + DAY).unwrap();
    assert_eq!(got.rate.len(), 2);
    assert!(got.premium.iter().all(Option::is_none));
    // Day two's carries it.
    let got = funding::settled(&tape(), None, D1 + DAY, D3).unwrap();
    assert_eq!(got.premium, [Some(0.0001)]);
}

#[test]
fn a_live_prediction_is_not_a_settlement() {
    // The window holds eight untimed funding rows and four timed ones.
    let got = funding::settled(&tape(), None, D1, D3).unwrap();
    assert_eq!(got.ts.len(), 3);
}

#[test]
fn live_funding_is_the_rows_galata_research_reads() {
    let got = funding::live(&tape(), None, D1, D3, false).unwrap();
    // No settlement among them, and every received row.
    assert_eq!(got.recv.len(), 7);
    same_live(&got, &expected("funding_live"));
}

#[test]
fn the_same_rate_pushed_three_times_collapses_to_its_first_receipt() {
    let got = funding::live(&tape(), None, D1, D3, true).unwrap();
    same_live(&got, &expected("funding_live_collapsed"));
    let btc: Vec<(i64, f64)> = (0..got.recv.len())
        .filter(|i| &*got.ticker[*i] == "BTC" && got.recv[*i] < D1 + DAY)
        .map(|i| (got.recv[i] - (D1 + 10 * HOUR), got.rate[i]))
        .collect();
    assert_eq!(
        btc,
        [
            (SECOND, 0.00001),
            (4 * SECOND, 0.00002),
            (5 * SECOND, 0.00001)
        ]
    );
}

#[test]
fn marks_are_the_rows_galata_research_reads() {
    let got = marks::marks(&tape(), None, D1, D3, false).unwrap();
    assert_eq!(got.len(), 6);
    same_marks(&got, &expected("marks"));
}

#[test]
fn a_venue_that_prints_no_index_has_none() {
    let got = marks::marks(&tape(), None, D1, D3, false).unwrap();
    assert!(got.index.iter().all(Option::is_none));
    assert!(got.mark.iter().all(Option::is_some));
}

#[test]
fn a_mark_that_returns_is_kept_when_collapsed() {
    let got = marks::marks(&tape(), None, D1, D3, true).unwrap();
    same_marks(&got, &expected("marks_collapsed"));
    let btc: Vec<f64> = (0..got.len())
        .filter(|i| &*got.ticker[*i] == "BTC" && got.recv[*i] < D1 + DAY)
        .map(|i| got.mark[i].unwrap())
        .collect();
    // 10, 10, 11, 10 as received.
    assert_eq!(btc, [10.0, 11.0, 10.0]);
}

#[test]
fn a_marks_segment_without_the_mid_is_refused_by_name() {
    let old = fixture().join("old-marks/tape");
    let refusal = marks::marks(&old, None, D1, D3, false).unwrap_err();
    assert!(refusal.contains("lacks mid"), "{refusal}");
    assert!(refusal.contains("kind=marks/date=2026-01-05"), "{refusal}");
    assert!(refusal.contains(".parquet"), "{refusal}");
}

#[test]
fn decimals_are_the_doubles_galata_research_reads() {
    let got = trades::trades(&tape(), None, D1, D3).unwrap();
    let want = expected("trades");
    let of = |id: &str| {
        (0..got.len())
            .find(|i| got.trade_id[*i].as_deref() == Some(id))
            .unwrap()
    };
    // 0.1: the nearest double.
    assert_eq!(got.price[of("a3")].to_bits(), 0.1_f64.to_bits());
    // 27 digits: the stored integer as a double over 10^18, which is what
    // polars gives and not always the nearest.
    let stored: i128 = 123_456_789_123_456_789_123_456_789;
    assert_eq!(
        got.size[of("a2")].to_bits(),
        (stored as f64 / 1e18).to_bits()
    );
    assert_eq!(
        Some(got.size[of("a2")].to_bits()),
        bits(&want, "size")[of("a2")]
    );
    assert_eq!(
        Some(got.price[of("a2")].to_bits()),
        bits(&want, "price")[of("a2")]
    );
    // 18 places, in a rate.
    let rates = funding::settled(&tape(), None, D1, D3).unwrap();
    let eth = rates.ticker.iter().position(|t| &**t == "ETH").unwrap();
    assert_eq!(
        Some(rates.rate[eth].to_bits()),
        bits(&expected("funding"), "rate")[eth]
    );
    assert_eq!(
        rates.rate[eth].to_bits(),
        (12_500_000_000_001_f64 / 1e18).to_bits()
    );
}

#[test]
fn the_frontier_is_the_least_newest_receipt_over_the_datasets() {
    let newest_quote = D1 + DAY + HOUR + SECOND;
    let newest_trade = D1 + DAY + HOUR + 3 * SECOND;
    assert_eq!(
        frontier::frontier(&tape(), &["quotes"]),
        Ok(Some(newest_quote))
    );
    assert_eq!(
        frontier::frontier(&tape(), &["trades"]),
        Ok(Some(newest_trade))
    );
    assert_eq!(
        frontier::frontier(&tape(), &["trades", "quotes"]),
        Ok(Some(newest_quote))
    );
    // A dataset the tape holds nothing of: no frontier at all.
    assert_eq!(frontier::frontier(&tape(), &["quotes", "book"]), Ok(None));
}

#[test]
fn a_read_waits_for_a_writer_that_releases() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let writer = galata_segments::hold(&root).unwrap();
    let started = std::time::Instant::now();
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(400));
        drop(writer);
    });
    let hold = frontier::held(&root, std::time::Duration::from_secs(20)).unwrap();
    assert!(started.elapsed() >= std::time::Duration::from_millis(350));
    assert_eq!(hold.mode(), galata_segments::Mode::Shared);
    release.join().unwrap();
}

#[test]
fn a_writer_that_does_not_finish_is_a_refusal_naming_the_hold() {
    let dir = tempfile::tempdir().unwrap();
    let _writer = galata_segments::hold(dir.path()).unwrap();
    let refusal = frontier::held(dir.path(), std::time::Duration::from_millis(300)).unwrap_err();
    assert!(refusal.contains(".compact.lock"), "{refusal}");
    assert!(refusal.contains("0.3 s"), "{refusal}");
}

#[test]
fn two_readers_hold_the_tape_together() {
    let dir = tempfile::tempdir().unwrap();
    let _one = frontier::held(dir.path(), std::time::Duration::from_millis(100)).unwrap();
    let _two = frontier::held(dir.path(), std::time::Duration::from_millis(100)).unwrap();
}

#[test]
fn a_stored_read_is_one_signals_rows_in_the_span() {
    // carry has three rows on the day and basis one; a copy of a segment
    // under a dot name stands for a file still being written.
    let carry = store::signal_rows(&tape(), "carry", D1, D1 + DAY).unwrap();
    assert_eq!(carry.len(), 3);
    assert!(carry.iter().all(|r| r.signal == "carry"));
    let basis = store::signal_rows(&tape(), "basis", D1, D1 + DAY).unwrap();
    assert_eq!(basis.len(), 1);
    assert_eq!(basis[0].value, Some(7.0));
    assert_eq!(
        basis[0].run_id,
        format!("basis-{}", D1 + 9 * HOUR + 901 * SECOND)
    );
}

#[test]
fn a_stored_read_keeps_to_its_span() {
    // Asofs at 09:00 (two rows) and 10:00 (one); the span's end is left out.
    let early = store::signal_rows(&tape(), "carry", D1 + 9 * HOUR, D1 + 10 * HOUR).unwrap();
    assert_eq!(early.len(), 2);
    assert!(
        store::signal_rows(&tape(), "carry", D1 + DAY, D3)
            .unwrap()
            .is_empty()
    );
    assert!(
        store::signal_rows(&tape(), "carry", D1, D1)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_segment_being_written_is_not_read() {
    let dir = tape().join("kind=signals/date=2026-01-05");
    assert!(dir.join(".writing.parquet").is_file());
    let all: usize = ["carry", "basis"]
        .iter()
        .map(|s| store::signal_rows(&tape(), s, D1, D1 + DAY).unwrap().len())
        .sum();
    assert_eq!(all, 4);
}
