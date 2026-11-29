//! One paper account: cash, holdings, open orders (`paper-execution`).

use std::collections::BTreeMap;

use galata_wire::{Num, Side, Ticker, Venue};
use serde::{Deserialize, Serialize};

use super::command::Place;

/// An instrument, as the engine keys it.
pub type Key = (Venue, Ticker);

/// The account's net position in one margined instrument: a perpetual or an
/// option.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Position {
    /// Signed: positive is long.
    pub size: Num,
    /// Average entry of the open size.
    pub entry: Num,
    /// Funding paid over this instrument's whole holding in the epoch.
    /// Positive is received.
    pub funding_all_time: Num,
    /// Funding since the position last opened from flat.
    pub funding_since_open: Num,
    /// An option past expiry with no index yet to settle it against.
    pub awaiting_settlement: bool,
}

/// What one fill did to a position: the size it closed and the PnL booked on
/// that part, by average cost.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Applied {
    /// The position before the fill.
    pub before: Num,
    /// The realised PnL on the closed part, before fees.
    pub realised: Num,
}

impl Position {
    /// Apply a fill of `size` (signed) at `price`.
    pub fn apply(&mut self, size: Num, price: Num) -> Applied {
        let before = self.size;
        let mut realised = Num::ZERO;
        if before.is_zero() || before.is_sign_positive() == size.is_sign_positive() {
            // Opening or adding: the entry is the size-weighted average.
            let total = before + size;
            self.entry =
                super::money((self.entry * before.abs() + price * size.abs()) / total.abs());
            if before.is_zero() {
                self.funding_since_open = Num::ZERO;
            }
            self.size = total;
        } else {
            let closed = size.abs().min(before.abs());
            let direction = if before.is_sign_positive() {
                Num::ONE
            } else {
                -Num::ONE
            };
            realised = (price - self.entry) * closed * direction;
            self.size = before + size;
            if self.size.is_zero() {
                self.entry = Num::ZERO;
            } else if self.size.is_sign_positive() != before.is_sign_positive() {
                // Reversed through flat: the remainder opened at this price.
                self.entry = price;
                self.funding_since_open = Num::ZERO;
            }
        }
        Applied { before, realised }
    }
}

/// One asset held in spot.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Holding {
    /// How much.
    pub quantity: Num,
    /// What the quantity held cost, in USDC.
    pub cost: Num,
}

/// An order resting, or being filled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Open {
    /// The order as placed, amended price and size included.
    pub place: Place,
    /// The order of acceptance across every account: fills share liquidity in
    /// this order.
    pub accepted: u64,
    /// What has filled.
    pub filled: Num,
    /// What has filled, times its price: the average is this over `filled`.
    pub filled_notional: Num,
    /// How many fills: each fill's trade id is `<order id>-<n>`.
    pub fills: u32,
    /// When it was accepted.
    pub placed_micros: i64,
}

impl Open {
    /// What is left to fill.
    pub fn remaining(&self) -> Num {
        self.place.size - self.filled
    }

    /// `+1` for a buy, `-1` for a sell.
    pub fn sign(&self) -> Num {
        sign(self.place.side)
    }
}

/// `+1` for a buy, `-1` for a sell.
pub fn sign(side: Side) -> Num {
    match side {
        Side::Bid => Num::ONE,
        Side::Ask => -Num::ONE,
    }
}

/// An order's last stated status, kept so that a late amend or cancel can be
/// refused naming it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Closed {
    /// `filled`, `cancelled`, `rejected`, `expired`.
    pub status: String,
}

/// One paper account.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Account {
    /// The epoch: 1 at creation, one more at each reset.
    pub epoch: u32,
    /// The epoch's starting cash.
    pub start_cash: Num,
    /// USDC.
    pub cash: Num,
    /// Net positions in perpetuals and options.
    #[serde(with = "super::pairs")]
    pub positions: BTreeMap<Key, Position>,
    /// Spot holdings, by asset.
    pub holdings: BTreeMap<String, Holding>,
    /// Open orders, by id.
    pub open: BTreeMap<String, Open>,
    /// Orders no longer open, by id, with their final status.
    pub closed: BTreeMap<String, Closed>,
    /// Whether equity was below maintenance margin when last valued.
    pub below_maintenance: bool,
    /// When its state was last published, to publish valuations at most once
    /// a second.
    pub published_micros: i64,
    /// Whether a price it holds moved since its state was last published.
    pub revalue: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(v: i64) -> Num {
        Num::from(v)
    }

    #[test]
    fn a_partial_close_realises_by_average_cost() {
        let mut p = Position::default();
        p.apply(n(2), n(90_000));
        let applied = p.apply(n(-1), n(92_000));
        assert_eq!(applied.realised, n(2_000));
        assert_eq!(applied.before, n(2));
        assert_eq!(p.size, n(1));
        assert_eq!(p.entry, n(90_000));
    }

    #[test]
    fn adding_averages_the_entry() {
        let mut p = Position::default();
        p.apply(n(1), n(100));
        p.apply(n(1), n(200));
        assert_eq!(p.entry, n(150));
    }

    #[test]
    fn a_reversal_opens_the_remainder_at_the_fill_price() {
        let mut p = Position::default();
        p.apply(n(-1), n(100));
        let applied = p.apply(n(3), n(90));
        assert_eq!(applied.realised, n(10), "the short gained 10");
        assert_eq!(p.size, n(2));
        assert_eq!(p.entry, n(90));
    }
}
