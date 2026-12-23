//! **A book between two times, for a calculator** (`add-normalized-trade-model`).
//!
//! A [`Snapshot`] holds what was held at a UTC window's start and end, what
//! happened between them, what each instrument is, and the prices at both
//! ends. It is built by `galata_book::bookings::snapshot` and read as JSON:
//! [`Snapshot::read`] refuses a version it does not know.
//!
//! # Reading one
//!
//! Nothing about a venue or a product is needed. [`Booked::effects`] states
//! what each booking changed, so for every strategy's holding:
//!
//! ```text
//! closing quantity = opening quantity + Σ effect.quantity      exactly
//! P&L = closing quantity × closing usd − opening quantity × opening usd
//!       + Σ (cash − fees + funding)
//! ```
//!
//! A figure is given only where [`Snapshot::missing`] is empty for it. The
//! format is described with an example in `docs/position-snapshot.md`.

use serde::{Deserialize, Serialize};

use crate::booking::{Booking, InstrumentId, PriceSource, Terms};
use crate::{Account, Num, Venue};

/// The version this build writes, and the only one it reads.
pub const SNAPSHOT_VERSION: u32 = 1;

/// What is held: an instrument's position, or a token. A token is one holding
/// whichever pair it was traded on.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Held {
    /// A token.
    Token {
        /// Where.
        venue: Venue,
        /// Which, by the name its price follows: `BTC` for `UBTC`.
        asset: String,
    },
    /// A perpetual or an option.
    Position(InstrumentId),
}

/// Why a figure is not stated.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Missing {
    /// No price is held for it.
    Price(Held),
    /// Its newest price is too old, or later than the moment valued.
    StalePrice(Held),
    /// A currency with neither a dollar equivalence nor a price.
    Rate(String),
    /// It traded, moved or was first held at a price that is not stated.
    TradePrice(Held),
    /// It was closed, and what it had cost is not known. The total does not
    /// need it; its realised part does.
    Entry(Held),
    /// A fee was charged and not stated.
    Fee(Held),
    /// The option has expired, and its settlement is not recorded.
    Settlement(InstrumentId),
    /// What the account held at the start is not known.
    Opening(InstrumentId),
    /// What the instrument is, is not known.
    Terms(InstrumentId),
    /// An event was not converted: what, and why.
    Unconverted(String),
    /// Held, and not measured: a borrow.
    Unmeasured(String),
}

/// A book between two times. All its times are UTC, in microseconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    /// [`SNAPSHOT_VERSION`].
    pub version: u32,
    /// The window's start: an event at it is in the window.
    pub from_micros: i64,
    /// The window's end: an event at it is in the next window.
    pub to_micros: i64,
    /// What was held at the start, before any event at it.
    pub opening: Vec<Position>,
    /// What was held at the end.
    pub closing: Vec<Position>,
    /// What happened between, in the order it is applied. Each is stated once,
    /// as its newest correction has it.
    pub bookings: Vec<Booked>,
    /// What every instrument named above is.
    pub terms: Vec<Terms>,
    /// The prices of what was held at the start.
    pub opening_prices: Vec<Price>,
    /// The prices of what was held at the end.
    pub closing_prices: Vec<Price>,
    /// Where a venue states a position at the end that differs. The positions
    /// above are never adjusted to it.
    pub differences: Vec<Difference>,
    /// What is not known. A total over an account with an entry here is not
    /// supported, except where only [`Missing::Entry`] is named.
    pub missing: Vec<Lacking>,
}

/// One strategy's holding on one account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    /// The account's venue; `paper` for a simulated one.
    pub venue: Venue,
    /// The account, by its alias.
    pub account: Account,
    /// A paper account's epoch.
    pub epoch: Option<u32>,
    /// Whose. `None` is what no strategy owns.
    pub strategy: Option<String>,
    /// What.
    pub held: Held,
    /// Signed, in the instrument's own units.
    pub quantity: Num,
    /// The average dollar cost of one unit, multiplier included. `None` where
    /// it is not known.
    pub entry_usd: Option<Num>,
}

/// A booking, and what it changed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Booked {
    /// What happened.
    pub booking: Booking,
    /// What it changed, one for each strategy and holding. Dollars moved into
    /// an account change nothing here.
    pub effects: Vec<Effect>,
}

/// What a booking changed in one strategy's holding. An amount that is not
/// known is `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Effect {
    /// Whose, as orders are attributed now.
    pub strategy: Option<String>,
    /// What. `None` is the account's own: a fee on no instrument.
    pub held: Option<Held>,
    /// The change in what is held.
    pub quantity: Num,
    /// Dollars received less paid for that change.
    pub cash: Option<Num>,
    /// Dollars charged, positive as a cost.
    pub fees: Option<Num>,
    /// Funding in dollars, positive when received.
    pub funding: Option<Num>,
}

/// The price of something held, and whose it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Price {
    /// Of what.
    pub held: Held,
    /// The instrument that states it: for a token, one of its pairs.
    pub instrument: InstrumentId,
    /// In the instrument's quote currency.
    pub price: Num,
    /// The dollar value of one unit held, multiplier included. `None` where
    /// the quote currency has no rate.
    pub usd: Option<Num>,
    /// Whose.
    pub source: PriceSource,
    /// As of when. One too old to use is listed as missing too.
    pub at_micros: i64,
}

/// A venue's stated position that differs from the calculated one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Difference {
    /// The account's venue.
    pub venue: Venue,
    /// The account.
    pub account: Account,
    /// Of what.
    pub held: Held,
    /// From the bookings, over every strategy.
    pub calculated: Num,
    /// By the venue.
    pub stated: Num,
    /// Stated less calculated.
    pub difference: Num,
}

/// Something not known, and whose.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Lacking {
    /// The account's venue, where one is known.
    pub venue: Option<Venue>,
    /// The account.
    pub account: Option<Account>,
    /// What is not known.
    pub what: Missing,
}

/// Why a snapshot was not read.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotReadError {
    /// A version this build does not know.
    #[error("snapshot version {0} is not supported; this reads version {SNAPSHOT_VERSION}")]
    Version(u32),
    /// Not a snapshot.
    #[error("not a snapshot: {0}")]
    Shape(#[from] serde_json::Error),
}

impl Snapshot {
    /// Read one from its JSON. The version is looked at first, so a later
    /// one is refused by its number and not by whatever changed in it.
    pub fn read(json: &str) -> Result<Snapshot, SnapshotReadError> {
        #[derive(Deserialize)]
        struct Versioned {
            version: u32,
        }
        let Versioned { version } = serde_json::from_str(json)?;
        if version != SNAPSHOT_VERSION {
            return Err(SnapshotReadError::Version(version));
        }
        Ok(serde_json::from_str(json)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_it_does_not_know_is_refused_by_its_number() {
        let later = r#"{"version": 2, "shape": "another"}"#;
        let refused = Snapshot::read(later).unwrap_err();
        assert!(matches!(refused, SnapshotReadError::Version(2)));
        assert!(refused.to_string().contains("version 2"), "{refused}");
        let unversioned = Snapshot::read("{}").unwrap_err();
        assert!(matches!(unversioned, SnapshotReadError::Shape(_)));
    }
}
