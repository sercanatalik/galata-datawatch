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
    // A day's partition at a time: the dataset holds the live rate beside the
    // settlements, about two million rows a day, and a carry reads 98 days.
    // A settlement is filed by its own time, so its receipts share a day.
    struct First {
        order: (i64, u64, u64),
        rate: Option<f64>,
        premium: Option<f64>,
    }
    // (series, settlement) -> its first receipt. Ordered as the output is.
    let mut first: BTreeMap<(Arc<str>, Arc<str>, i64), First> = BTreeMap::new();
    let mut place = 0u64;
    read::by_day(tape_root, &ask, lo, hi, tickers, |ticks| {
        for row in 0..ticks.len() {
            place += 1;
            let Some(at) = ticks.at[row].filter(|at| *at >= lo && *at < hi) else {
                continue;
            };
            let found = First {
                order: (ticks.recv[row], ticks.seq[row], place),
                rate: ticks.floats[0][row],
                premium: ticks.floats[1][row],
            };
            match first.entry((ticks.venue_name(row), ticks.ticker_name(row), at)) {
                std::collections::btree_map::Entry::Occupied(mut seen) => {
                    if found.order < seen.get().order {
                        seen.insert(found);
                    }
                }
                std::collections::btree_map::Entry::Vacant(free) => {
                    free.insert(found);
                }
            }
        }
        Ok(())
    })?;
    let mut out = Settled::default();
    for ((venue, ticker, at), found) in first {
        let rate = found
            .rate
            .ok_or_else(|| "a row holds no rate".to_string())?;
        out.venue.push(venue);
        out.ticker.push(ticker);
        out.ts.push(at);
        out.rate.push(rate);
        out.premium.push(found.premium);
        out.recv.push(found.order.0);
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
