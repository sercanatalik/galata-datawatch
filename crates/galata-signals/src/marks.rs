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
