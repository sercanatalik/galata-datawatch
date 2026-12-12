//! **The book's top**, read off the tape as `gr.market.quotes` reads it.
//!
//! - **Every row as received.** No dedupe: none of 1,242,843 quotes repeated
//!   a (ticker, time) on 2026-09-25.
//! - **In order**: venue, ticker, venue time, message, place in the read.
//! - **A stated spread is the venue's**, absent where it states none
//!   (Hyperliquid), never zero.
//!
//! A day was 1.2 million rows on 2026-09-25 and 12.9 million on 2026-12-10
//! (`design/measured.md`): read an hour or a day, as the calculators do, not
//! a month. Venue and instrument names are shared across rows for that
//! reason. The whole of 2026-12-10 took 5.2 GB to read.

use std::path::Path;
use std::sync::Arc;

use galata_wire::Kind;

use crate::read::{self, Ask};

/// Quotes, every row, in order.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Quotes {
    /// Shared names: millions of rows, a handful of venues and instruments.
    pub venue: Vec<Arc<str>>,
    pub ticker: Vec<Arc<str>>,
    /// The venue's time, in microseconds.
    pub ts: Vec<i64>,
    pub bid_px: Vec<Option<f64>>,
    pub ask_px: Vec<Option<f64>>,
    pub bid_sz: Vec<Option<f64>>,
    pub ask_sz: Vec<Option<f64>>,
    pub bid_spread: Vec<Option<f64>>,
    pub ask_spread: Vec<Option<f64>>,
    /// The receipt, in microseconds.
    pub recv: Vec<i64>,
}

impl Quotes {
    pub fn len(&self) -> usize {
        self.ts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ts.is_empty()
    }
}

/// The quotes with a venue time in `[lo, hi)`, of `tickers` or of every
/// instrument.
pub fn quotes(
    tape_root: &Path,
    tickers: Option<&[String]>,
    lo: i64,
    hi: i64,
) -> Result<Quotes, String> {
    let ask = Ask {
        kind: Kind::Quotes,
        floats: &[
            "bid_px",
            "ask_px",
            "bid_sz",
            "ask_sz",
            "bid_spread",
            "ask_spread",
        ],
        optional: &[],
        texts: &[],
    };
    let ticks = read::read(tape_root, &ask, lo, hi, tickers)?;
    let mut rows = read::timed(&ticks, lo, hi);
    rows.sort_by(|a, b| {
        (ticks.series(*a), ticks.at[*a], ticks.seq[*a], *a).cmp(&(
            ticks.series(*b),
            ticks.at[*b],
            ticks.seq[*b],
            *b,
        ))
    });
    let mut out = Quotes::default();
    for row in rows {
        out.venue.push(ticks.venue_name(row));
        out.ticker.push(ticks.ticker_name(row));
        out.ts.push(ticks.at[row].expect("a timed row"));
        out.bid_px.push(ticks.floats[0][row]);
        out.ask_px.push(ticks.floats[1][row]);
        out.bid_sz.push(ticks.floats[2][row]);
        out.ask_sz.push(ticks.floats[3][row]);
        out.bid_spread.push(ticks.floats[4][row]);
        out.ask_spread.push(ticks.floats[5][row]);
        out.recv.push(ticks.recv[row]);
    }
    Ok(out)
}
