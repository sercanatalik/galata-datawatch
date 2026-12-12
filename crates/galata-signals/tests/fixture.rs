//! **Writes the fixture tape** under `tests/fixture/`. Not run with the
//! tests: the fixture is committed, and `tests/readers.rs` reads it.
//!
//! ```text
//!   cargo test -p galata-signals --test fixture -- --ignored
//!   (cd py/signals && uv run python tests/write_reader_fixture.py)
//! ```
//!
//! Run both when a case is added, in that order: the second reads what the
//! first wrote, through galata-research, and writes `expected/`.
//!
//! Synthetic throughout: three instruments on one venue over two days, each
//! row there for one rule (`tests/fixture/README.md` lists them).

use std::path::{Path, PathBuf};
use std::str::FromStr;

use arrow::record_batch::RecordBatch;
use galata_datawatch::signals;
use galata_datawatch::tape::{PRUNE_ON, Row, Tape, check_layout};
use galata_signals::rows;
use galata_wire::{Envelope, Event, Funding, Mark, Num, Quote, Side, Ticker, Trade, Venue};

pub const DAY: i64 = 86_400_000_000;
pub const HOUR: i64 = 3_600_000_000;
pub const SECOND: i64 = 1_000_000;
pub const MILLI: i64 = 1_000;
/// 2026-01-05, a Monday.
pub const D1: i64 = 20_458 * DAY;
pub const D2: i64 = D1 + DAY;

fn here() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixture")
}

fn num(text: &str) -> Num {
    Num::from_str(text).unwrap()
}

fn some(text: &str) -> Option<Num> {
    Some(num(text))
}

fn row(seq: u64, ticker: &str, at: Option<i64>, recv: i64, event: Event) -> Row {
    Row {
        stream_seq: seq,
        source_recv_micros: recv,
        envelope: Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new(ticker).unwrap(),
            at,
            recv,
            event,
        )
        .stamped(seq),
    }
}

// One argument per column of a trade: a struct would only restate them.
#[allow(clippy::too_many_arguments)]
fn trade(
    seq: u64,
    ticker: &str,
    at: i64,
    recv: i64,
    px: &str,
    sz: &str,
    side: Side,
    id: Option<&str>,
) -> Row {
    let event = Event::Trade(Trade {
        price: num(px),
        size: num(sz),
        aggressor: side,
        trade_id: id.map(str::to_string),
    });
    row(seq, ticker, Some(at), recv, event)
}

fn quote(
    seq: u64,
    ticker: &str,
    at: i64,
    recv: i64,
    bid: &str,
    ask: &str,
    bid_sz: Option<&str>,
) -> Row {
    let event = Event::Quote(Quote {
        bid_px: some(bid),
        ask_px: some(ask),
        bid_sz: bid_sz.map(num),
        ask_sz: some("2.5"),
        bid_spread: None,
        ask_spread: None,
    });
    row(seq, ticker, Some(at), recv, event)
}

fn funding(
    seq: u64,
    ticker: &str,
    at: Option<i64>,
    recv: i64,
    rate: &str,
    premium: Option<&str>,
) -> Row {
    let event = Event::Funding(Funding {
        rate: num(rate),
        next_micros: None,
        premium: premium.map(num),
    });
    row(seq, ticker, at, recv, event)
}

fn mark(seq: u64, ticker: &str, recv: i64, mark: &str, oi: Option<&str>) -> Row {
    let event = Event::Mark(Mark {
        mark: some(mark),
        index: None,
        oracle: some("10.25"),
        open_interest: oi.map(num),
        mid: some(mark),
        premium: some("0.0001"),
    });
    row(seq, ticker, None, recv, event)
}

fn commit(tape: &mut Tape, rows: Vec<Row>) -> Vec<PathBuf> {
    for r in rows {
        tape.take(r);
    }
    tape.commit().unwrap()
}

/// Rewrite a segment without one column, keeping its name and labels: a
/// segment as an older datawatch wrote it.
fn without(path: &Path, column: &str) {
    let segment = galata_segments::Segment::open(path).unwrap();
    let labels = segment.labels();
    let batches = segment.read_where(&[]).unwrap();
    let schema = batches[0].schema();
    let keep: Vec<usize> = (0..schema.fields().len())
        .filter(|i| schema.field(*i).name() != column)
        .collect();
    let all = arrow::compute::concat_batches(&schema, &batches).unwrap();
    let narrowed: RecordBatch = all.project(&keep).unwrap();
    let name = path.file_name().unwrap().to_str().unwrap().to_string();
    let cursor = galata_segments::Cursor::parse(&name).unwrap();
    let dir = path.parent().unwrap();
    std::fs::remove_file(path).unwrap();
    let labels: Vec<(&str, &str)> = labels
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let written = galata_segments::write_segment_labelled(
        dir,
        cursor,
        &narrowed,
        galata_segments::Codec::Zstd,
        &PRUNE_ON,
        &labels,
    )
    .unwrap();
    assert_eq!(written.file_name().unwrap().to_str().unwrap(), name);
}

fn signal(
    name: &str,
    measure: &str,
    ticker: &str,
    asof: i64,
    computed: i64,
    value: f64,
) -> rows::Row {
    rows::Row {
        signal: name.to_string(),
        horizon: "1h".to_string(),
        measure: measure.to_string(),
        ticker_i: ticker.to_string(),
        ticker_j: None,
        h: 1,
        value: Some(value),
        absent: None,
        n_eff: None,
        asof_micros: asof,
        target_micros: asof + HOUR,
        computed_micros: computed,
        fitted_through_micros: None,
        fit_from_micros: None,
        model: "fixture".to_string(),
        params: "{}".to_string(),
        fitted: false,
        after_gap: false,
        code: "fixture".to_string(),
        run_id: format!("{name}-{computed}"),
    }
}

#[test]
#[ignore = "writes tests/fixture; run by hand when a case is added"]
fn write_the_fixture() {
    let root = here();
    for sub in ["tape", "old-marks"] {
        let _ = std::fs::remove_dir_all(root.join(sub));
    }
    let tape_root = root.join("tape");
    let mut tape = Tape::open(&tape_root);
    let t = D1 + 10 * HOUR;

    // The first receipt of everything on day one.
    let first = commit(
        &mut tape,
        vec![
            // Three trades of one message sharing one millisecond, their ids
            // out of order; the prices are the decimals the conversion is
            // held on.
            trade(
                100,
                "BTC",
                t + MILLI,
                t + SECOND,
                "0.1",
                "1",
                Side::Bid,
                Some("a3"),
            ),
            trade(
                100,
                "BTC",
                t + MILLI,
                t + SECOND,
                "71234.5",
                "0.25",
                Side::Ask,
                Some("a1"),
            ),
            trade(
                100,
                "BTC",
                t + MILLI,
                t + SECOND,
                "98765.432109876543210987",
                "123456789.123456789123456789",
                Side::Bid,
                Some("a2"),
            ),
            trade(
                101,
                "ETH",
                t + 2 * SECOND,
                t + 3 * SECOND,
                "3141.592653589793238",
                "4",
                Side::Ask,
                Some("e1"),
            ),
            // The last instant of [10:00, 11:00), and the first after it.
            trade(
                102,
                "BTC",
                t + HOUR - MILLI,
                t + HOUR,
                "71235",
                "1",
                Side::Bid,
                Some("b9"),
            ),
            trade(
                103,
                "BTC",
                t + HOUR,
                t + HOUR + SECOND,
                "71236",
                "1",
                Side::Bid,
                Some("b10"),
            ),
            // Two quotes in one millisecond, one message.
            quote(
                400,
                "BTC",
                t + 5 * MILLI,
                t + SECOND,
                "100",
                "101",
                Some("3"),
            ),
            quote(400, "BTC", t + 5 * MILLI, t + SECOND, "100.5", "101", None),
            quote(
                401,
                "ETH",
                t + 6 * MILLI,
                t + SECOND,
                "3141.5",
                "3141.75",
                Some("1"),
            ),
            // A settlement, and the live prediction around it: the same rate
            // three times, a new one, and the first again.
            funding(
                500,
                "BTC",
                Some(D1 + 8 * HOUR),
                D1 + 8 * HOUR + SECOND,
                "0.0000125",
                None,
            ),
            funding(
                500,
                "ETH",
                Some(D1 + 8 * HOUR),
                D1 + 8 * HOUR + SECOND,
                "0.000012500000000001",
                None,
            ),
            funding(501, "BTC", None, t + SECOND, "0.00001", None),
            funding(502, "BTC", None, t + 2 * SECOND, "0.00001", None),
            funding(503, "BTC", None, t + 3 * SECOND, "0.00001", None),
            funding(504, "BTC", None, t + 4 * SECOND, "0.00002", None),
            funding(505, "BTC", None, t + 5 * SECOND, "0.00001", None),
            funding(506, "ETH", None, t + SECOND, "-0.00003", None),
            // A repeated mark, a new one, and one that returns.
            mark(600, "BTC", t + SECOND, "10", Some("5")),
            mark(601, "BTC", t + 2 * SECOND, "10", Some("5")),
            mark(602, "BTC", t + 3 * SECOND, "11", Some("5")),
            mark(603, "BTC", t + 4 * SECOND, "10", Some("5")),
            mark(604, "ETH", t + SECOND, "3141.6", None),
        ],
    );
    // A second segment in the same partitions: a replayed trade, 40 seconds
    // on; another instrument; and the settlement fetched again.
    let second = commit(
        &mut tape,
        vec![
            trade(
                200,
                "BTC",
                t + MILLI,
                t + 41 * SECOND,
                "71234.5",
                "0.25",
                Side::Ask,
                Some("a1"),
            ),
            trade(
                201,
                "CL",
                t + 5 * SECOND,
                t + 41 * SECOND,
                "62.37",
                "10",
                Side::Bid,
                Some("c1"),
            ),
            funding(
                520,
                "BTC",
                Some(D1 + 8 * HOUR),
                D1 + 9 * HOUR,
                "0.0000125",
                None,
            ),
        ],
    );
    // Day two, written by a datawatch that carries the premium.
    let u = D2 + HOUR;
    commit(
        &mut tape,
        vec![
            trade(
                300,
                "BTC",
                u,
                u + SECOND,
                "71300",
                "1",
                Side::Bid,
                Some("d1"),
            ),
            // Two trades the venue gave no id.
            trade(
                301,
                "CL",
                u + SECOND,
                u + 2 * SECOND,
                "62.4",
                "1",
                Side::Bid,
                None,
            ),
            trade(
                302,
                "CL",
                u + 2 * SECOND,
                u + 3 * SECOND,
                "62.5",
                "2",
                Side::Ask,
                None,
            ),
            quote(402, "BTC", u, u + SECOND, "71299", "71301", Some("1")),
            funding(
                540,
                "BTC",
                Some(D2 + 8 * HOUR),
                D2 + 8 * HOUR + SECOND,
                "0.00002",
                Some("0.0001"),
            ),
            funding(541, "BTC", None, u + SECOND, "0.00002", None),
            mark(605, "BTC", u + SECOND, "12", Some("6")),
        ],
    );
    // Day one's funding is from before the premium was carried.
    for path in first.iter().chain(&second) {
        if path.to_string_lossy().contains("kind=funding") {
            without(path, "premium");
        }
    }

    // Stored signals: two signals in one span, and a file still being written.
    let carry = [
        signal(
            "carry",
            "funding",
            "BTC",
            D1 + 9 * HOUR,
            D1 + 9 * HOUR + 900 * SECOND,
            0.1,
        ),
        signal(
            "carry",
            "funding",
            "ETH",
            D1 + 9 * HOUR,
            D1 + 9 * HOUR + 900 * SECOND,
            0.2,
        ),
        signal(
            "carry",
            "funding",
            "BTC",
            D1 + 10 * HOUR,
            D1 + 10 * HOUR + 900 * SECOND,
            0.3,
        ),
    ];
    let basis = [signal(
        "basis",
        "basis",
        "BTC",
        D1 + 9 * HOUR,
        D1 + 9 * HOUR + 901 * SECOND,
        7.0,
    )];
    for run in [&carry[..2], &carry[2..], &basis[..]] {
        let batch = rows::batch(run).unwrap();
        signals::write(
            &tape_root,
            run[0].computed_micros,
            &run[0].run_id,
            "fixture",
            &batch,
        )
        .unwrap();
    }
    let dir = tape_root.join("kind=signals").join("date=2026-01-05");
    let any = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .next()
        .unwrap()
        .path();
    std::fs::copy(&any, dir.join(".writing.parquet")).unwrap();

    let problems = check_layout(&tape_root);
    assert!(problems.is_empty(), "{problems:?}");

    // A tape whose marks predate `mid`: a read of it is refused.
    let old = root.join("old-marks/tape");
    let mut tape = Tape::open(&old);
    for path in commit(
        &mut tape,
        vec![mark(700, "BTC", t + SECOND, "10", Some("5"))],
    ) {
        without(&path, "mid");
    }
}
