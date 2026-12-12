//! **Marks**, read off the tape as `gr.clocks.marks` reads them.
//!
//! Mark, oracle, mid, index, open interest and premium, as received: the
//! channel carries no venue time, so the window is in receipt time and the
//! days read are receipt days. `index` is absent on Hyperliquid, which
//! prints none; `mid` is the book's midpoint as the venue printed it.
//!
//! `collapse` drops consecutive identical rows (30% of pushes), keeping the
//! first receipt of each state.
//!
//! **Every segment in the window must hold all six.** A segment from before
//! datawatch carried `mid` and `premium` is refused by name: the tape is a
//! cache, and the remedy is to rebuild it.

use std::path::Path;
use std::sync::Arc;

use galata_wire::Kind;

use crate::read::{self, Ask};

/// The six values, in the order galata-research names them.
pub const VALUES: [&str; 6] = ["mark", "oracle", "mid", "index", "open_interest", "premium"];

/// Marks, as received.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Marks {
    /// Shared names: millions of rows, a handful of venues and instruments.
    pub venue: Vec<Arc<str>>,
    pub ticker: Vec<Arc<str>>,
    /// The receipt, in microseconds.
    pub recv: Vec<i64>,
    pub mark: Vec<Option<f64>>,
    pub oracle: Vec<Option<f64>>,
    pub mid: Vec<Option<f64>>,
    pub index: Vec<Option<f64>>,
    pub open_interest: Vec<Option<f64>>,
    pub premium: Vec<Option<f64>>,
}

impl Marks {
    pub fn len(&self) -> usize {
        self.recv.len()
    }

    pub fn is_empty(&self) -> bool {
        self.recv.is_empty()
    }
}

/// The marks received in `[lo, hi)`.
pub fn marks(
    tape_root: &Path,
    tickers: Option<&[String]>,
    lo: i64,
    hi: i64,
    collapse: bool,
) -> Result<Marks, String> {
    let ask = Ask {
        kind: Kind::Marks,
        floats: &VALUES,
        optional: &[],
        texts: &[],
    };
    let ticks = read::read(tape_root, &ask, lo, hi, tickers)?;
    let mut out = Marks::default();
    for row in read::untimed(&ticks, lo, hi, collapse) {
        out.venue.push(ticks.venue_name(row));
        out.ticker.push(ticks.ticker_name(row));
        out.recv.push(ticks.recv[row]);
        out.mark.push(ticks.floats[0][row]);
        out.oracle.push(ticks.floats[1][row]);
        out.mid.push(ticks.floats[2][row]);
        out.index.push(ticks.floats[3][row]);
        out.open_interest.push(ticks.floats[4][row]);
        out.premium.push(ticks.floats[5][row]);
    }
    Ok(out)
}

/// One print of the marks channel, as received.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Print<'a> {
    pub venue: &'a str,
    pub ticker: &'a str,
    /// The receipt, in microseconds.
    pub recv: i64,
    pub mark: Option<f64>,
    pub oracle: Option<f64>,
    pub premium: Option<f64>,
    pub open_interest: Option<f64>,
}

/// A partition is read this far past each end of the window, and each row
/// then kept by its own receipt: a venue-timed row is filed by the venue's
/// clock, which its receipt trails.
const SLACK: i64 = 60_000_000;

/// Every print received in `[lo, hi)`, handed to `each` **a UTC day's
/// partition at a time** and never held: within a day by venue, instrument,
/// receipt and message, no row collapsed, and **a row the venue timed
/// included** (`py/signals` reads the dataset by receipt alone). A
/// calculator that keeps a few numbers per instrument and minute holds those
/// and one day of the tape. A tape with no marks at all hands nothing.
pub fn received(
    tape_root: &Path,
    tickers: Option<&[String]>,
    lo: i64,
    hi: i64,
    mut each: impl FnMut(Print<'_>),
) -> Result<(), String> {
    let ask = Ask {
        kind: Kind::Marks,
        floats: &VALUES,
        optional: &[],
        texts: &[],
    };
    let read = read::by_day(tape_root, &ask, lo - SLACK, hi + SLACK, tickers, |ticks| {
        // By receipt whatever the venue timed: a venue that stamps its marks
        // is read by the same clock as one that does not.
        let mut rows: Vec<usize> = (0..ticks.len())
            .filter(|r| ticks.recv[*r] >= lo && ticks.recv[*r] < hi)
            .collect();
        rows.sort_by_key(|r| (ticks.series(*r), ticks.recv[*r], ticks.seq[*r], *r));
        for row in rows {
            each(Print {
                venue: ticks.venue(row),
                ticker: ticks.ticker(row),
                recv: ticks.recv[row],
                mark: ticks.floats[0][row],
                oracle: ticks.floats[1][row],
                premium: ticks.floats[5][row],
                open_interest: ticks.floats[4][row],
            });
        }
        Ok(())
    });
    match read {
        Err(why) if why.starts_with("the tape holds no ") => Ok(()),
        other => other,
    }
}
