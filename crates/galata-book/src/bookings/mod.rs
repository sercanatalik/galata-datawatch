//! **An account's record as bookings** (`add-normalized-trade-model`).
//!
//! [`convert`] reads recorded events and reference data and gives
//! [`Booking`]s: a pure function, so bookings are rebuilt and never stored.
//! Each venue's conventions are read in [`venues`] and nowhere after it.
//!
//! **Nothing is guessed.** An event that cannot be stated as a booking is an
//! [`Unconverted`], with its reason, and a total over the account is
//! incomplete while one stands.

mod context;
mod openings;
mod pnl;
mod positions;
mod reference;
mod snapshot;
pub mod venues;

#[cfg(test)]
mod pnl_tests;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::booking::{Booking, BookingId, Contract, Detail, Terms};
use galata_wire::{Account, Envelope, Event, Kind, Venue};

pub use context::{FRESH_MICROS, Marks};
pub use openings::{Holding, Openings, openings};
pub use pnl::{Figures, Group, GroupBy, MixedSources, Pnl, Prices, Row, pnl};
pub use positions::{Books, Dollars, Line, LineKey, Owners, Start, books, books_from, standing};
pub use reference::Reference;
pub use snapshot::{MixedEpochs, Unmeasured, Window, borrows, snapshot};
pub use venues::Conversion;

/// The ledger update that starts a paper account's epoch.
const PAPER_EPOCH: &str = "paper_epoch";

/// One venue's converter: what an event of an account says happened, at the
/// time given.
pub type Converter = fn(&Record<'_>, &Envelope, i64) -> Conversion;

/// The converters, by the venue whose accounts they read.
#[derive(Debug, Clone)]
pub struct Converters(BTreeMap<String, Converter>);

impl Default for Converters {
    fn default() -> Converters {
        Converters(BTreeMap::new())
            .with(venues::HYPERLIQUID, venues::hyperliquid)
            .with(venues::DERIVE, venues::derive)
            .with(venues::PAPER, venues::paper)
    }
}

impl Converters {
    /// These, and one more venue's.
    pub fn with(mut self, venue: &str, converter: Converter) -> Converters {
        self.0.insert(venue.to_string(), converter);
        self
    }
}

/// What a converter may read beside the event: the reference data, and the
/// rest of the same account's record.
#[derive(Debug)]
pub struct Record<'a> {
    /// What instruments are.
    pub reference: &'a Reference,
    /// The account's venue.
    pub venue: &'a Venue,
    /// The venue marks held.
    pub marks: &'a Marks,
    fills: Vec<&'a galata_wire::Fill>,
    trades: BTreeSet<&'a str>,
    epochs: Vec<i64>,
}

impl<'a> Record<'a> {
    fn of(
        reference: &'a Reference,
        marks: &'a Marks,
        venue: &'a Venue,
        events: &[&'a Envelope],
    ) -> Record<'a> {
        let fills: Vec<_> = events
            .iter()
            .filter_map(|e| match &e.event {
                Event::Fill(f) => Some(f),
                _ => None,
            })
            .collect();
        let epochs: BTreeSet<i64> = events
            .iter()
            .filter(|e| matches!(&e.event, Event::LedgerUpdate(u) if u.kind == PAPER_EPOCH))
            .filter_map(|e| e.at_micros)
            .collect();
        Record {
            reference,
            venue,
            marks,
            trades: fills.iter().map(|f| f.trade_id.as_str()).collect(),
            fills,
            epochs: epochs.into_iter().collect(),
        }
    }

    /// Whether the account's fills hold this trade.
    pub fn has_trade(&self, trade_id: &str) -> bool {
        self.trades.contains(trade_id)
    }

    /// The perpetual this account's own fills traded under a name, for a row
    /// that names no venue.
    fn perpetual(&self, dex: Option<&str>, market: &str) -> Result<Terms, String> {
        let venues: BTreeSet<&str> = self
            .fills
            .iter()
            .filter(|f| f.dex.as_deref() == dex && f.market == market)
            .filter_map(|f| f.instrument_venue.as_deref())
            .collect();
        let mut found = Vec::new();
        for venue in venues {
            let venue = Venue::new(venue).map_err(|e| e.to_string())?;
            // One whose terms are not known might be the one meant.
            let terms = self.reference.get(&venue, dex, market)?;
            if terms.contract == Contract::Perpetual {
                found.push(terms);
            }
        }
        match found.len() {
            1 => Ok(found.remove(0)),
            0 => Err("it names no venue, and no fill of the account's says which".into()),
            _ => Err("it names no venue, and the account's fills name more than one".into()),
        }
    }

    /// Which paper epoch a moment is in, from 1. `None` for a real account.
    fn epoch(&self, at: i64) -> Result<Option<u32>, String> {
        if self.venue.as_str() != venues::PAPER {
            return Ok(None);
        }
        match self.epochs.partition_point(|start| *start <= at) {
            0 => Err("it is older than the paper account's first epoch".into()),
            n => u32::try_from(n).map(Some).map_err(|e| e.to_string()),
        }
    }
}

/// An event no booking was made of, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unconverted {
    /// The account's venue, where the row names one.
    pub venue: Option<Venue>,
    /// The account. `None` for a row that is no account's.
    pub account: Option<Account>,
    /// What kind of event.
    pub kind: Kind,
    /// When it happened, where stated.
    pub at_micros: Option<i64>,
    /// The instrument, as the event names it.
    pub market: Option<String>,
    /// Why.
    pub why: String,
}

/// A record converted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Converted {
    /// By time.
    pub bookings: Vec<Booking>,
    /// What could not be booked.
    pub unconverted: Vec<Unconverted>,
    /// Derive fills booked as trades that do not state whether they were
    /// transfers: rows recorded before the mark was kept.
    pub transfer_not_stated: usize,
}

/// State read from an account, which is no event of it.
fn is_state(event: &Event) -> bool {
    matches!(
        event,
        Event::Margin(_)
            | Event::Position(_)
            | Event::AccountSeen(_)
            | Event::EventsReach(_)
            | Event::Balance(_)
            | Event::BorrowLend(_)
            | Event::LendHealth(_)
            | Event::PortfolioMargin(_)
            | Event::TokenMargin(_)
            | Event::MarginState(_)
            | Event::PositionState(_)
            | Event::Collateral(_)
            | Event::Order(_)
            | Event::OrderUpdate(_)
            | Event::PnlPoint(_)
            | Event::StateSet(_)
    )
}

/// **Every account's events as bookings**, in time order, each event once.
///
/// The events may be of several accounts, in any order, and may repeat. One
/// read again with a different figure is a correction of the first, which
/// stays. Account state (balances, positions, orders) is no event and is
/// passed over.
///
/// `marks` prices what a Derive liquidation took, and gives each fill the
/// price it is measured against.
pub fn convert(
    events: &[Envelope],
    reference: &Reference,
    marks: &Marks,
    converters: &Converters,
) -> Converted {
    let mut out = Converted::default();
    let mut accounts: BTreeMap<(&Venue, &Account), Vec<&Envelope>> = BTreeMap::new();
    for e in events.iter().filter(|e| !is_state(&e.event)) {
        match e.venue().zip(e.account()) {
            Some(key) => accounts.entry(key).or_default().push(e),
            None => out
                .unconverted
                .push(unconverted(e, "it is no account's event".into())),
        }
    }
    for ((venue, account), mut rows) in accounts {
        let record = Record::of(reference, marks, venue, &rows);
        rows.sort_by_key(|e| (e.recv_micros, e.at_micros));
        // Each booking's first statement, what it says now, and how often it
        // was revised.
        let mut held: BTreeMap<BookingId, (Booking, Detail, u32)> = BTreeMap::new();
        for e in rows {
            // A fill restated is read as the fill it now is, and so corrects
            // the booking its first statement made.
            let restated;
            let e = match &e.event {
                Event::FillRevision(f) => {
                    restated = Envelope {
                        event: Event::Fill(f.clone()),
                        ..e.clone()
                    };
                    &restated
                }
                _ => e,
            };
            let made = (|| {
                let converter = converters
                    .0
                    .get(venue.as_str())
                    .ok_or_else(|| format!("no converter reads accounts on {venue}"))?;
                let at = e.at_micros.ok_or("it states no time")?;
                Ok::<_, String>((record.epoch(at)?, at, converter(&record, e, at)?))
            })();
            let (epoch, at_micros, details) = match made {
                Ok(made) => made,
                Err(why) => {
                    let row = unconverted(e, why);
                    if !out.unconverted.contains(&row) {
                        out.unconverted.push(row);
                    }
                    continue;
                }
            };
            for detail in details {
                let booking = Booking {
                    venue: venue.clone(),
                    account: account.clone(),
                    epoch,
                    at_micros,
                    recv_micros: e.recv_micros,
                    detail,
                };
                let id = booking.id();
                let Some((first, says, revisions)) = held.get_mut(&id) else {
                    if matches!(&e.event, Event::Fill(f) if f.is_transfer.is_none())
                        && venue.as_str() == venues::DERIVE
                    {
                        out.transfer_not_stated += 1;
                    }
                    out.bookings.push(booking.clone());
                    held.insert(id, (booking.clone(), booking.detail, 0));
                    continue;
                };
                if *says == booking.detail {
                    continue;
                }
                match first.corrected(
                    *revisions + 1,
                    Some(booking.detail.clone()),
                    at_micros,
                    e.recv_micros,
                ) {
                    Ok(correction) => {
                        *revisions += 1;
                        *says = booking.detail;
                        out.bookings.push(correction);
                    }
                    Err(why) => out.unconverted.push(unconverted(e, why.to_string())),
                }
            }
        }
    }
    marks.attach(&mut out.bookings);
    out.bookings
        .sort_by_cached_key(|b| (b.at_micros, b.recv_micros, b.id()));
    out
}

fn unconverted(e: &Envelope, why: String) -> Unconverted {
    Unconverted {
        venue: e.venue().cloned(),
        account: e.account().cloned(),
        kind: e.kind(),
        at_micros: e.at_micros,
        market: match &e.event {
            Event::Fill(f) => Some(f.market.clone()),
            Event::FundingPayment(p) => Some(p.ticker.as_str().to_string()),
            Event::OptionSettlement(s) => Some(s.instrument.clone()),
            _ => None,
        },
        why,
    }
}
