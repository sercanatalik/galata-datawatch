//! **Funding**, read off the tape as `gr.clocks.funding` and
//! `gr.clocks.funding_live` read it.
//!
//! The dataset holds two things, told apart by the venue's time:
//!
//! - **Settled** ([`settled`]): the rate charged at each hour, which the
//!   venue timed. One row per (venue, ticker, settlement): the first receipt,
//!   since the walk fetches a settlement again. The premium the rate was
//!   computed from rides beside it, absent where the tape predates datawatch
//!   carrying it; the rates load either way.
//! - **Live** ([`live`]): the venue's current prediction, pushed about once a
//!   second with no venue time, so read by receipt. The rate changed on 8% of
//!   pushes; `collapse` keeps the first receipt of each rate, and is off by
//!   default so that "unchanged" never reads as "not received".

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use galata_wire::Kind;

use crate::read::{self, Ask};

/// Settled funding, one row per settlement.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Settled {
    /// Shared names: millions of rows, a handful of venues and instruments.
    pub venue: Vec<Arc<str>>,
    pub ticker: Vec<Arc<str>>,
    /// The settlement, on the venue's clock, in microseconds.
    pub ts: Vec<i64>,
    pub rate: Vec<f64>,
    pub premium: Vec<Option<f64>>,
    /// The first receipt, in microseconds.
    pub recv: Vec<i64>,
}

/// The live prediction, as received.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Live {
    /// Shared names: millions of rows, a handful of venues and instruments.
    pub venue: Vec<Arc<str>>,
    pub ticker: Vec<Arc<str>>,
    /// The receipt, in microseconds.
    pub recv: Vec<i64>,
    pub rate: Vec<f64>,
}

/// The settlements with a venue time in `[lo, hi)`.
pub fn settled(
    tape_root: &Path,
    tickers: Option<&[String]>,
    lo: i64,
    hi: i64,
) -> Result<Settled, String> {
    let ask = Ask {
        kind: Kind::Funding,
        floats: &["rate"],
        optional: &["premium"],
        texts: &[],
    };
    let ticks = read::read(tape_root, &ask, lo, hi, tickers)?;
    // (series, settlement) -> its first receipt. Ordered as the output is.
    let mut first: BTreeMap<(&str, &str, i64), usize> = BTreeMap::new();
    for row in read::timed(&ticks, lo, hi) {
        let (venue, ticker) = ticks.series(row);
        let id = (venue, ticker, ticks.at[row].expect("a timed row"));
        match first.get(&id) {
            Some(seen)
                if (ticks.recv[*seen], ticks.seq[*seen], *seen)
                    <= (ticks.recv[row], ticks.seq[row], row) => {}
            _ => {
                first.insert(id, row);
            }
        }
    }
    let mut out = Settled::default();
    for ((venue, ticker, at), row) in first {
        let _ = (venue, ticker);
        out.venue.push(ticks.venue_name(row));
        out.ticker.push(ticks.ticker_name(row));
        out.ts.push(at);
        out.rate.push(ticks.required(0, row, "rate")?);
        out.premium.push(ticks.floats[1][row]);
        out.recv.push(ticks.recv[row]);
    }
    Ok(out)
}

/// The predictions received in `[lo, hi)`.
pub fn live(
    tape_root: &Path,
    tickers: Option<&[String]>,
    lo: i64,
    hi: i64,
    collapse: bool,
) -> Result<Live, String> {
    let ask = Ask {
        kind: Kind::Funding,
        floats: &["rate"],
        optional: &[],
        texts: &[],
    };
    let ticks = read::read(tape_root, &ask, lo, hi, tickers)?;
    let mut out = Live::default();
    for row in read::untimed(&ticks, lo, hi, collapse) {
        out.venue.push(ticks.venue_name(row));
        out.ticker.push(ticks.ticker_name(row));
        out.recv.push(ticks.recv[row]);
        out.rate.push(ticks.required(0, row, "rate")?);
    }
    Ok(out)
}
