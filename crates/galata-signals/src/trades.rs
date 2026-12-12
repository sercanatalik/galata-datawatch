//! **Executions**, read off the tape as `gr.market.trades` reads them.
//!
//! - **Counted once.** A venue that replays recent history on reconnect sends
//!   an execution again (2.75% of rows, re-sent 17 s to 708 s later,
//!   2026-09-25). One row per (venue, ticker, trade id): the first receipt,
//!   by receipt time, then message, then place in the read.
//! - **In a total order.** Up to 983 trades share one millisecond and one
//!   message, and a trade id is not ordered, so ties keep the venue's order:
//!   venue, ticker, venue time, message, place.
//! - **A trade with no id** cannot be told from another: per (venue, ticker)
//!   those rows are one execution here, as they are one group there. No
//!   venue on the tape states none (Hyperliquid always does).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use galata_wire::Kind;

use crate::read::{self, Ask};

/// Executions, one row each, in the venue's order.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Trades {
    /// Shared names: millions of rows, a handful of venues and instruments.
    pub venue: Vec<Arc<str>>,
    pub ticker: Vec<Arc<str>>,
    /// The venue's time, in microseconds.
    pub ts: Vec<i64>,
    pub price: Vec<f64>,
    pub size: Vec<f64>,
    /// Which side crossed, as stored.
    pub aggressor: Vec<String>,
    pub trade_id: Vec<Option<String>>,
    /// The first receipt, in microseconds.
    pub recv: Vec<i64>,
}

impl Trades {
    pub fn len(&self) -> usize {
        self.ts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ts.is_empty()
    }
}

/// The executions with a venue time in `[lo, hi)`, of `tickers` or of every
/// instrument.
pub fn trades(
    tape_root: &Path,
    tickers: Option<&[String]>,
    lo: i64,
    hi: i64,
) -> Result<Trades, String> {
    let ask = Ask {
        kind: Kind::Trades,
        floats: &["price", "size"],
        optional: &[],
        texts: &["aggressor", "trade_id"],
    };
    let ticks = read::read(tape_root, &ask, lo, hi, tickers)?;
    // (series, trade id) -> its first receipt.
    let mut first: BTreeMap<(u32, Option<&str>), usize> = BTreeMap::new();
    for row in read::timed(&ticks, lo, hi) {
        let id = (ticks.key[row], ticks.texts[1][row].as_deref());
        match first.get(&id) {
            Some(seen)
                if (ticks.recv[*seen], ticks.seq[*seen], *seen)
                    <= (ticks.recv[row], ticks.seq[row], row) => {}
            _ => {
                first.insert(id, row);
            }
        }
    }
    let mut rows: Vec<usize> = first.into_values().collect();
    rows.sort_by(|a, b| {
        (ticks.series(*a), ticks.at[*a], ticks.seq[*a], *a).cmp(&(
            ticks.series(*b),
            ticks.at[*b],
            ticks.seq[*b],
            *b,
        ))
    });
    let mut out = Trades::default();
    for row in rows {
        out.venue.push(ticks.venue_name(row));
        out.ticker.push(ticks.ticker_name(row));
        out.ts.push(ticks.at[row].expect("a timed row"));
        out.price.push(ticks.required(0, row, "price")?);
        out.size.push(ticks.required(1, row, "size")?);
        out.aggressor.push(
            ticks.texts[0][row]
                .clone()
                .ok_or("a trade holds no aggressor")?,
        );
        out.trade_id.push(ticks.texts[1][row].clone());
        out.recv.push(ticks.recv[row]);
    }
    Ok(out)
}
