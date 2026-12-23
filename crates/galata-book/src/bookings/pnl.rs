//! **P&L by one rule**: closing value less opening value plus net cash.
//!
//! Prices are given, never looked up, so the same rule states official P&L
//! from venue marks and model P&L from a calculator's fair values.

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::booking::{InstrumentId, PriceSource};
use galata_wire::snapshot::{Held, Missing, Price};
use galata_wire::{Account, Num, Venue};

use super::positions::Spoils;
use super::{Books, Dollars, FRESH_MICROS, Line, LineKey, Marks, Openings, Reference, Unconverted};

/// The prices a moment is valued at, all of one source.
#[derive(Debug, Clone, PartialEq)]
pub struct Prices {
    /// Whose.
    pub source: PriceSource,
    /// The moment valued.
    pub at_micros: i64,
    units: BTreeMap<Held, Stated>,
}

/// A price as it was stated.
#[derive(Debug, Clone, PartialEq)]
struct Stated {
    at: i64,
    by: InstrumentId,
    price: Num,
    /// The dollar value of one unit.
    unit: Result<Num, Missing>,
}

impl Prices {
    /// None yet.
    pub fn new(source: PriceSource, at_micros: i64) -> Prices {
        Prices {
            source,
            at_micros,
            units: BTreeMap::new(),
        }
    }

    /// The venues' newest marks for everything `books` holds.
    pub fn marks(
        books: &Books,
        marks: &Marks,
        reference: &Reference,
        dollars: Dollars<'_>,
    ) -> Prices {
        let mut prices = Prices::new(PriceSource::VenueMark, books.at_micros);
        let held = books.lines.values().filter(|l| !l.ledger.size.is_zero());
        for id in held.flat_map(|l| &l.instruments) {
            if let Some(mark) = marks.newest(id, books.at_micros) {
                prices.state(id, mark.price, mark.at_micros, reference, dollars);
            }
        }
        prices
    }

    /// A price of an instrument, in its quote currency, and when it was
    /// stated. The newest of several stands: a token may be priced by any of
    /// its pairs. One of an instrument with no terms prices nothing.
    pub fn state(
        &mut self,
        id: &InstrumentId,
        price: Num,
        stated_micros: i64,
        reference: &Reference,
        dollars: Dollars<'_>,
    ) {
        let (Ok(terms), Ok(held)) = (reference.of(id), reference.held(id)) else {
            return;
        };
        let newest = self.units.get(&held);
        if newest.is_none_or(|s| s.at <= stated_micros) {
            let unit = dollars
                .of(&terms.quote, self.at_micros)
                .map(|rate| price * terms.multiplier * rate);
            let stated = Stated {
                at: stated_micros,
                by: id.clone(),
                price,
                unit,
            };
            self.units.insert(held, stated);
        }
    }

    /// The price held of something, as a snapshot states it.
    pub(super) fn stated(&self, held: &Held) -> Option<Price> {
        self.units.get(held).map(|s| Price {
            held: held.clone(),
            instrument: s.by.clone(),
            price: s.price,
            usd: s.unit.clone().ok(),
            source: self.source.clone(),
            at_micros: s.at,
        })
    }

    /// What a line's holding is worth.
    pub(super) fn value(&self, held: Option<&Held>, line: &Line) -> Result<Num, Missing> {
        let (Some(held), false) = (held, line.ledger.size.is_zero()) else {
            return Ok(Num::ZERO);
        };
        // At the moment itself it is still held, and priced: what happens then
        // is after the books.
        if let Held::Position(id) = held
            && line.expiry_micros.is_some_and(|at| at < self.at_micros)
        {
            return Err(Missing::Settlement(id.clone()));
        }
        let stated = self
            .units
            .get(held)
            .ok_or_else(|| Missing::Price(held.clone()))?;
        if !(0..=FRESH_MICROS).contains(&(self.at_micros - stated.at)) {
            return Err(Missing::StalePrice(held.clone()));
        }
        let unit = stated.unit.clone()?;
        Ok(line.ledger.size * unit)
    }
}

/// P&L in dollars, by part. A part or total that cannot be supported is
/// `None`, and `missing` says why.
#[derive(Debug, Clone, PartialEq)]
pub struct Figures {
    /// Realised, by average cost.
    pub realised: Option<Num>,
    /// The change in what is unrealised.
    pub unrealised: Option<Num>,
    /// Fees, positive when charged.
    pub fees: Option<Num>,
    /// Funding, positive when received.
    pub funding: Option<Num>,
    /// Realised, plus the change in unrealised, less fees, plus funding.
    pub total: Option<Num>,
    /// What is missing.
    pub missing: BTreeSet<Missing>,
}

impl Default for Figures {
    fn default() -> Figures {
        let zero = Some(Num::ZERO);
        Figures {
            realised: zero,
            unrealised: zero,
            fees: zero,
            funding: zero,
            total: zero,
            missing: BTreeSet::new(),
        }
    }
}

impl Figures {
    fn add(&mut self, other: &Figures) {
        let sum = |a: &mut Option<Num>, b: Option<Num>| *a = a.zip(b).map(|(a, b)| a + b);
        sum(&mut self.realised, other.realised);
        sum(&mut self.unrealised, other.unrealised);
        sum(&mut self.fees, other.fees);
        sum(&mut self.funding, other.funding);
        sum(&mut self.total, other.total);
        self.missing.extend(other.missing.iter().cloned());
    }

    fn nothing_known(why: Missing) -> Figures {
        Figures {
            realised: None,
            unrealised: None,
            fees: None,
            funding: None,
            total: None,
            missing: [why].into(),
        }
    }
}

/// One line's P&L.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// Whose, and on what.
    pub key: LineKey,
    /// What its price follows.
    pub underlying: Option<String>,
    /// How much.
    pub figures: Figures,
}

/// P&L over a window, from its start up to its end.
#[derive(Debug, Clone, PartialEq)]
pub struct Pnl {
    /// Its start.
    pub from_micros: i64,
    /// Its end, which is not in it.
    pub to_micros: i64,
    /// Whose prices it is by.
    pub source: PriceSource,
    /// Every line. Every grouping is a sum of these.
    pub rows: Vec<Row>,
}

/// How to group P&L.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupBy {
    /// By account.
    Account,
    /// By the account's venue.
    Venue,
    /// By strategy.
    Strategy,
    /// By underlying.
    Underlying,
    /// By what is held.
    Instrument,
}

/// One group. `None` within one is what belongs to none: it is shown, so the
/// groups always sum to the total.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Group {
    /// An account, and a paper one's epoch.
    Account(Venue, Account, Option<u32>),
    /// A venue.
    Venue(Venue),
    /// A strategy.
    Strategy(Option<String>),
    /// An underlying.
    Underlying(Option<String>),
    /// A holding.
    Instrument(Option<Held>),
}

impl Pnl {
    /// The whole.
    pub fn total(&self) -> Figures {
        let mut total = Figures::default();
        self.rows.iter().for_each(|r| total.add(&r.figures));
        total
    }

    /// By group.
    pub fn by(&self, by: GroupBy) -> BTreeMap<Group, Figures> {
        let mut out: BTreeMap<Group, Figures> = BTreeMap::new();
        for r in &self.rows {
            let k = &r.key;
            let group = match by {
                GroupBy::Account => Group::Account(k.venue.clone(), k.account.clone(), k.epoch),
                GroupBy::Venue => Group::Venue(k.venue.clone()),
                GroupBy::Strategy => Group::Strategy(k.strategy.clone()),
                GroupBy::Underlying => Group::Underlying(r.underlying.clone()),
                GroupBy::Instrument => Group::Instrument(k.held.clone()),
            };
            out.entry(group).or_default().add(&r.figures);
        }
        out
    }
}

/// The two ends of a window were priced by different sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a window's two ends are priced by different sources")]
pub struct MixedSources;

/// **P&L between two books of one fold** ([`super::books`]), each with the
/// prices of its moment.
///
/// `unconverted` and `openings` are what the record could not state: an event
/// in the window with no booking, or a holding whose start is not known,
/// leaves its account without a total.
pub fn pnl(
    (open, open_prices): (&Books, &Prices),
    (close, close_prices): (&Books, &Prices),
    unconverted: &[Unconverted],
    openings: &[((&Venue, &Account), &Openings)],
) -> Result<Pnl, MixedSources> {
    if open_prices.source != close_prices.source {
        return Err(MixedSources);
    }
    let none = Line::default();
    let mut rows: Vec<Row> = close
        .lines
        .iter()
        .map(|(key, now)| {
            let was = open.lines.get(key).unwrap_or(&none);
            let held = key.held.as_ref();
            let values = (open_prices.value(held, was), close_prices.value(held, now));
            Row {
                key: key.clone(),
                underlying: now.underlying.clone(),
                figures: figures(was, now, values),
            }
        })
        .collect();

    // What is not converted does not say which epoch of a paper account it is
    // of, so each one with a line is left without a total.
    let mut epochs: BTreeMap<(&Venue, &Account), BTreeSet<Option<u32>>> = BTreeMap::new();
    for k in close.lines.keys() {
        let of = epochs.entry((&k.venue, &k.account)).or_default();
        of.insert(k.epoch);
    }
    let unstated = |venue: &Venue, account: &Account, why: Missing| -> Vec<Row> {
        let own = [None].into();
        let of = epochs.get(&(venue, account)).unwrap_or(&own);
        of.iter()
            .map(|epoch| Row {
                key: LineKey {
                    venue: venue.clone(),
                    account: account.clone(),
                    epoch: *epoch,
                    strategy: None,
                    held: None,
                },
                underlying: None,
                figures: Figures::nothing_known(why.clone()),
            })
            .collect()
    };
    let within = |at: i64| (open.at_micros..close.at_micros).contains(&at);
    for u in unconverted {
        // One of no stated account is no account's, and one of no stated
        // time may be in any window.
        if let (Some(venue), Some(alias)) = (&u.venue, &u.account)
            && u.at_micros.is_none_or(within)
        {
            rows.extend(unstated(venue, alias, u.into()));
        }
    }
    for ((venue, alias), openings) in openings {
        for id in &openings.unknown {
            rows.extend(unstated(venue, alias, Missing::Opening(id.clone())));
        }
    }
    Ok(Pnl {
        from_micros: open.at_micros,
        to_micros: close.at_micros,
        source: close_prices.source.clone(),
        rows,
    })
}

fn figures(
    was: &Line,
    now: &Line,
    values: (Result<Num, Missing>, Result<Num, Missing>),
) -> Figures {
    let since = &now.unknown[was.unknown.len()..];
    let known = |spoils: Spoils| !since.iter().any(|(s, _)| *s == spoils);
    let mut missing: BTreeSet<Missing> = since.iter().map(|(_, why)| why.clone()).collect();
    let (opening, closing) = values;
    missing.extend(
        [&opening, &closing]
            .into_iter()
            .filter_map(|v| v.clone().err()),
    );

    let traded = known(Spoils::Trade)
        .then(|| closing.ok().zip(opening.ok()))
        .flatten()
        .map(|(closing, opening)| closing - opening + now.cash - was.cash);
    let realised = (known(Spoils::Trade) && known(Spoils::Realised))
        .then(|| now.ledger.realised - was.ledger.realised);
    let fees = known(Spoils::Fees).then(|| now.ledger.fees - was.ledger.fees);
    let funding = known(Spoils::Funding).then(|| now.ledger.funding - was.ledger.funding);
    Figures {
        realised,
        // What the rule states less what average cost realised of it.
        unrealised: traded.zip(realised).map(|(t, r)| t - r),
        fees,
        funding,
        total: (|| Some(traded? - fees? + funding?))(),
        missing,
    }
}
