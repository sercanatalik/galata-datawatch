//! What bookings leave held, by account and strategy.
//!
//! Every figure is in US dollars: a price is taken as **the dollar value of
//! one unit** (price × multiplier × the quote currency's rate) where it
//! enters, so nothing after it depends on the product or the venue.

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::booking::{
    Attribution, Booking, BookingId, Contract, Detail, InstrumentId, Money, Moved, Subject, Terms,
};
use galata_wire::snapshot::{Effect, Held, Missing};
use galata_wire::{Account, Num, Venue};

use super::{Reference, Unconverted};
use crate::accounting::{Ledger, Split, split_by_signed_share};
use crate::assets::{Assets, Kind};

impl Reference {
    /// What holding an instrument is.
    pub fn held(&self, id: &InstrumentId) -> Result<Held, String> {
        self.of(id).map(|terms| held_by(&terms))
    }
}

fn held_by(terms: &Terms) -> Held {
    match terms.contract {
        Contract::Spot => Held::Token {
            venue: terms.instrument.venue.clone(),
            asset: terms.underlying.clone(),
        },
        _ => Held::Position(terms.instrument.clone()),
    }
}

/// **What currencies are worth.** A configured stablecoin is a dollar; any
/// other currency needs a price.
#[derive(Clone, Copy)]
pub struct Dollars<'a> {
    /// The stablecoins and aliases.
    pub assets: &'a Assets,
    /// What a unit of an asset was worth at a moment, where that is known.
    pub rate: &'a dyn Fn(&str, i64) -> Option<Num>,
}

impl std::fmt::Debug for Dollars<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dollars").finish_non_exhaustive()
    }
}

impl Dollars<'_> {
    /// The asset a currency is a holding of; `None` for a dollar.
    fn token(&self, currency: &str) -> Option<String> {
        match self.assets.kind(currency) {
            _ if currency == "USD" => None,
            Kind::Stablecoin => None,
            Kind::Factor(asset) => Some(asset),
        }
    }

    /// What a unit of a currency was worth at a moment.
    pub fn of(&self, currency: &str, at: i64) -> Result<Num, Missing> {
        match self.token(currency) {
            None => Ok(Num::ONE),
            Some(asset) => (self.rate)(&asset, at).ok_or_else(|| Missing::Rate(currency.into())),
        }
    }
}

/// Whose and of what a line is.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LineKey {
    /// The account's venue.
    pub venue: Venue,
    /// The account.
    pub account: Account,
    /// A paper account's epoch.
    pub epoch: Option<u32>,
    /// The strategy. `None` is what no strategy owns.
    pub strategy: Option<String>,
    /// What is held. `None` is the account's own: a fee on no instrument.
    pub held: Option<Held>,
}

/// Which figures an unknown leaves unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Spoils {
    /// What was traded: the total and both its parts.
    Trade,
    /// The realised part alone.
    Realised,
    /// Fees, and the total.
    Fees,
    /// Funding, and the total.
    Funding,
}

/// One strategy's holding in one account, and what it has made since the
/// first booking.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Line {
    /// Size, average entry, realised P&L, fees and funding, in dollars.
    pub ledger: Ledger,
    /// Cash received less paid for everything traded, in dollars. What was
    /// moved in or first held counts as bought at its price then.
    pub cash: Num,
    /// What its price follows.
    pub underlying: Option<String>,
    /// The instruments it was traded as: for a token, its pairs.
    pub instruments: BTreeSet<InstrumentId>,
    /// When it expires, for an option.
    pub expiry_micros: Option<i64>,
    /// What is not known, in time order. Only ever added to.
    pub(super) unknown: Vec<(Spoils, Missing)>,
}

/// Every line, as of a moment.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Books {
    /// The moment: bookings before it are in, and none at it.
    pub at_micros: i64,
    /// The lines.
    pub lines: BTreeMap<LineKey, Line>,
}

/// One thing a strategy can own, in one account.
type Owned = (Venue, Account, Option<u32>, Subject);

/// **Which strategy owns what**: the newest attribution of each subject.
#[derive(Debug, Clone, Default)]
pub struct Owners(BTreeMap<Owned, (i64, String)>);

impl Owners {
    /// From the attributions' history, in any order; of two decided at one
    /// moment the later in the list stands.
    pub fn of<'a>(history: impl IntoIterator<Item = &'a Attribution>) -> Owners {
        let mut owners = BTreeMap::new();
        for a in history {
            let key = (
                a.venue.clone(),
                a.account.clone(),
                a.epoch,
                a.subject.clone(),
            );
            let newest = owners
                .get(&key)
                .is_none_or(|(at, _)| *at <= a.decided_at_micros);
            if newest {
                owners.insert(key, (a.decided_at_micros, a.strategy.clone()));
            }
        }
        Owners(owners)
    }

    fn owner(&self, b: &Booking, subject: Subject) -> Option<String> {
        let key = (b.venue.clone(), b.account.clone(), b.epoch, subject);
        self.0.get(&key).map(|(_, strategy)| strategy.clone())
    }
}

/// **What stands after corrections**: each booking that is not withdrawn,
/// with what its newest revision says. Corrections themselves are left out.
pub fn standing<'a>(
    bookings: impl IntoIterator<Item = &'a Booking>,
) -> Vec<(&'a Booking, &'a Detail)> {
    // The newest revision, what it says, and the booking it is of. A
    // correction whose original is not among these stands in its place.
    let mut newest: BTreeMap<BookingId, (u32, Option<&Detail>, &Booking)> = BTreeMap::new();
    for b in bookings {
        let (id, revision, says) = match &b.detail {
            Detail::Correction(c) => (
                BookingId {
                    key: c.replaces.clone(),
                    ..b.id()
                },
                c.revision,
                c.revised.as_deref(),
            ),
            detail => (b.id(), 0, Some(detail)),
        };
        match newest.get_mut(&id) {
            None => {
                newest.insert(id, (revision, says, b));
            }
            Some(held) => {
                if revision == 0 {
                    held.2 = b;
                }
                if revision > held.0 {
                    (held.0, held.1) = (revision, says);
                }
            }
        }
    }
    newest
        .into_values()
        .filter_map(|(_, says, b)| Some((b, says?)))
        .collect()
}

/// The order bookings of one moment are taken in: a settlement closes what
/// that moment's fills left, and funding falls on what is held after both.
fn rank(detail: &Detail) -> u8 {
    match detail {
        Detail::OpeningBalance(_) => 0,
        Detail::Fill(_) | Detail::Transfer(_) | Detail::Correction(_) => 1,
        Detail::Settlement(_) => 2,
        Detail::Fee(_) => 3,
        Detail::Funding(_) => 4,
    }
}

/// **The books at each of `times`**, which are in ascending order.
///
/// A fill follows its order's strategy. Funding, and what a liquidation took,
/// fall on each strategy by its signed share; a settlement closes each one's
/// own position. What has no owner is a line of its own, so the strategies
/// and it always sum to the account.
pub fn books(
    bookings: &[Booking],
    owners: &Owners,
    reference: &Reference,
    dollars: Dollars<'_>,
    times: &[i64],
) -> Vec<Books> {
    let record = (bookings, owners, reference, dollars);
    fold(record, &[], times, |_, _, _| {})
}

/// **Where a strategy's P&L begins** (`strategy-pnl-start`): what it made
/// before is dropped, and what it held then is entered at its price then.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Start {
    /// Whose.
    pub strategy: String,
    /// From when.
    pub at_micros: i64,
    /// The dollar value then of one unit of what it held. What is not here
    /// has an entry that is not known.
    pub units: BTreeMap<Held, Num>,
}

/// [`books`], each strategy in `starts` from its start on: books of an
/// earlier moment hold it as it began.
pub fn books_from(
    bookings: &[Booking],
    owners: &Owners,
    reference: &Reference,
    dollars: Dollars<'_>,
    starts: &[Start],
    times: &[i64],
) -> Vec<Books> {
    let record = (bookings, owners, reference, dollars);
    fold(record, starts, times, |_, _, _| {})
}

/// [`books`], handing over each booking before the last of `times`, as it
/// stands and in the order it is applied, with what it changed.
pub(super) fn books_and_effects(
    bookings: &[Booking],
    owners: &Owners,
    reference: &Reference,
    dollars: Dollars<'_>,
    times: &[i64],
    each: impl FnMut(&Booking, &Detail, Vec<Effect>),
) -> Vec<Books> {
    fold((bookings, owners, reference, dollars), &[], times, each)
}

type Recorded<'a> = (&'a [Booking], &'a Owners, &'a Reference, Dollars<'a>);

fn fold(
    (bookings, owners, reference, dollars): Recorded<'_>,
    starts: &[Start],
    times: &[i64],
    mut each: impl FnMut(&Booking, &Detail, Vec<Effect>),
) -> Vec<Books> {
    let mut starts: Vec<&Start> = starts.iter().collect();
    starts.sort_by_key(|s| s.at_micros);
    let mut starts = starts.into_iter().peekable();
    let mut events = standing(bookings);
    events.sort_by_cached_key(|(b, d)| (b.at_micros, rank(d), b.recv_micros, b.id()));
    let mut fold = Fold {
        owners,
        reference,
        dollars,
        lines: BTreeMap::new(),
        holders: BTreeMap::new(),
        effects: Vec::new(),
    };
    let mut out: Vec<Books> = Vec::with_capacity(times.len());
    let mut events = events.into_iter().peekable();
    for &at_micros in times {
        loop {
            // A start comes before what happened at its moment.
            let next = events.peek().map(|(b, _)| b.at_micros);
            let until = next.map_or(at_micros, |next| next.min(at_micros));
            if let Some(start) = starts.next_if(|s| s.at_micros <= until) {
                fold.start(start, &mut out);
            } else if let Some((b, detail)) = events.next_if(|(b, _)| b.at_micros < at_micros) {
                fold.take(b, detail);
                each(b, detail, std::mem::take(&mut fold.effects));
            } else {
                break;
            }
        }
        out.push(Books {
            at_micros,
            lines: fold.lines.clone(),
        });
    }
    out
}

/// One account's holding, whoever's it is.
type Shared = (Venue, Account, Option<u32>, Held);

struct Fold<'a> {
    owners: &'a Owners,
    reference: &'a Reference,
    dollars: Dollars<'a>,
    lines: BTreeMap<LineKey, Line>,
    /// The strategies with a line in each holding.
    holders: BTreeMap<Shared, BTreeSet<Option<String>>>,
    /// What the booking being taken has changed.
    effects: Vec<Effect>,
}

impl Fold<'_> {
    /// Begin a strategy's P&L here, in the books already taken as well.
    fn start(&mut self, start: &Start, taken: &mut [Books]) {
        let whose = |key: &LineKey| key.strategy.as_ref() == Some(&start.strategy);
        for books in taken.iter_mut() {
            books.lines.retain(|key, _| !whose(key));
        }
        for (key, line) in self.lines.iter_mut().filter(|(key, _)| whose(key)) {
            let unit = key.held.as_ref().and_then(|held| start.units.get(held));
            let size = line.ledger.size;
            line.ledger = Ledger {
                size,
                entry: unit.copied().unwrap_or_default(),
                entry_unknown: unit.is_none() && !size.is_zero(),
                ..Ledger::default()
            };
            line.cash = Num::ZERO;
            line.unknown.clear();
            for books in taken.iter_mut() {
                books.lines.insert(key.clone(), line.clone());
            }
        }
    }

    fn line(&mut self, b: &Booking, strategy: Option<String>, held: Option<Held>) -> &mut Line {
        if let Some(held) = &held {
            self.holders
                .entry((b.venue.clone(), b.account.clone(), b.epoch, held.clone()))
                .or_default()
                .insert(strategy.clone());
        }
        let key = LineKey {
            venue: b.venue.clone(),
            account: b.account.clone(),
            epoch: b.epoch,
            strategy,
            held,
        };
        self.lines.entry(key).or_default()
    }

    /// What the booking being taken does to one line.
    fn effect(&mut self, strategy: Option<String>, held: Option<Held>) -> &mut Effect {
        let same = |e: &Effect| e.strategy == strategy && e.held == held;
        let at = self.effects.iter().position(same).unwrap_or_else(|| {
            self.effects.push(Effect {
                strategy,
                held,
                quantity: Num::ZERO,
                cash: Some(Num::ZERO),
                fees: Some(Num::ZERO),
                funding: Some(Num::ZERO),
            });
            self.effects.len() - 1
        });
        &mut self.effects[at]
    }

    /// A change in what a line holds, at the dollar value of one unit.
    fn change(
        &mut self,
        b: &Booking,
        strategy: Option<String>,
        held: Held,
        quantity: Num,
        unit: Result<Num, Missing>,
    ) {
        let effect = self.effect(strategy.clone(), Some(held.clone()));
        effect.quantity += quantity;
        effect.cash = effect
            .cash
            .zip(unit.as_ref().ok())
            .map(|(cash, unit)| cash - quantity * unit);
        let line = self.line(b, strategy, Some(held.clone()));
        let closes = line.ledger.unknown_closes;
        line.ledger.fill_at(quantity, unit.as_ref().ok().copied());
        match unit {
            Ok(unit) => {
                line.cash -= quantity * unit;
                if line.ledger.unknown_closes > closes {
                    line.unknown.push((Spoils::Realised, Missing::Entry(held)));
                }
            }
            Err(why) => line.unknown.push((Spoils::Trade, why)),
        }
    }

    /// Dollars charged to a line, or why they are not known.
    fn cost(
        &mut self,
        b: &Booking,
        strategy: Option<String>,
        held: Option<Held>,
        dollars: Result<Num, Missing>,
    ) {
        let effect = self.effect(strategy.clone(), held.clone());
        effect.fees = effect.fees.zip(dollars.clone().ok()).map(|(a, b)| a + b);
        let line = self.line(b, strategy, held);
        match dollars {
            Ok(dollars) => line.ledger.fees += dollars,
            Err(why) => {
                line.ledger.unknown_costs += 1;
                line.unknown.push((Spoils::Fees, why));
            }
        }
    }

    /// Each strategy's size of one holding, those that hold none left out.
    fn sizes(&self, b: &Booking, held: &Held) -> Vec<(Option<String>, Num)> {
        let shared = (b.venue.clone(), b.account.clone(), b.epoch, held.clone());
        let Some(strategies) = self.holders.get(&shared) else {
            return Vec::new();
        };
        let size = |strategy: &Option<String>| {
            let key = LineKey {
                venue: b.venue.clone(),
                account: b.account.clone(),
                epoch: b.epoch,
                strategy: strategy.clone(),
                held: Some(held.clone()),
            };
            self.lines
                .get(&key)
                .map(|l| l.ledger.size)
                .unwrap_or_default()
        };
        strategies
            .iter()
            .map(|s| (s.clone(), size(s)))
            .filter(|(_, size)| !size.is_zero())
            .collect()
    }

    /// What of `amount` falls on each strategy: its signed share, or all of
    /// it on no strategy where the account holds nothing net.
    fn shares(&self, b: &Booking, held: &Held, amount: Num) -> Vec<(Option<String>, Num)> {
        match split_by_signed_share(&self.sizes(b, held), amount) {
            Split::Parts(parts) => parts,
            Split::Unattributed => vec![(None, amount)],
        }
    }

    /// A change in an instrument held, at the dollar value of one unit.
    fn trade(
        &mut self,
        b: &Booking,
        strategy: Option<String>,
        terms: &Terms,
        quantity: Num,
        unit: Result<Num, Missing>,
    ) {
        let line = self.line(b, strategy.clone(), Some(held_by(terms)));
        line.underlying = Some(terms.underlying.clone());
        line.instruments.insert(terms.instrument.clone());
        if let Contract::Option(option) = &terms.contract {
            line.expiry_micros = Some(option.expiry_micros);
        }
        self.change(b, strategy, held_by(terms), quantity, unit);
    }

    /// A change in a token held.
    fn token(
        &mut self,
        b: &Booking,
        strategy: Option<String>,
        venue: &Venue,
        asset: String,
        quantity: Num,
        unit: Result<Num, Missing>,
    ) {
        let held = Held::Token {
            venue: venue.clone(),
            asset: asset.clone(),
        };
        let line = self.line(b, strategy.clone(), Some(held.clone()));
        line.underlying = Some(asset);
        self.change(b, strategy, held, quantity, unit);
    }

    /// A cost on a line. One in a token leaves less of that token held too,
    /// as if sold for the dollars it cost.
    fn charge(
        &mut self,
        b: &Booking,
        strategy: Option<String>,
        held: Option<Held>,
        venue: &Venue,
        cost: &Money,
    ) {
        let rate = self.dollars.of(&cost.currency, b.at_micros);
        if let Some(asset) = self.dollars.token(&cost.currency) {
            self.token(
                b,
                strategy.clone(),
                venue,
                asset,
                -cost.amount,
                rate.clone(),
            );
        }
        self.cost(b, strategy, held, rate.map(|rate| cost.amount * rate));
    }

    /// The dollar value of one unit at a stated price.
    fn unit(&self, b: &Booking, terms: &Terms, price: Option<Num>) -> Result<Num, Missing> {
        let price = price.ok_or_else(|| Missing::TradePrice(held_by(terms)))?;
        Ok(price * terms.multiplier * self.dollars.of(&terms.quote, b.at_micros)?)
    }

    fn take(&mut self, b: &Booking, detail: &Detail) {
        if let Err(why) = self.book(b, detail) {
            let line = self.line(b, None, None);
            line.unknown.push((Spoils::Trade, why));
        }
    }

    fn book(&mut self, b: &Booking, detail: &Detail) -> Result<(), Missing> {
        let reference = self.reference;
        let terms = |id: &InstrumentId| {
            let known = reference.of(id);
            known.map_err(|_| Missing::Terms(id.clone()))
        };
        let opening = |id: &InstrumentId| Subject::OpeningBalance {
            instrument: id.clone(),
        };
        match detail {
            Detail::Fill(f) => {
                let terms = terms(&f.instrument)?;
                let held = held_by(&terms);
                let unit = self.unit(b, &terms, f.price);
                let parts = if f.forced {
                    self.shares(b, &held, f.quantity)
                } else {
                    let order_id = f.order_id.clone();
                    let owner = self.owners.owner(b, Subject::Order { order_id });
                    vec![(owner, f.quantity)]
                };
                let venue = &f.instrument.venue;
                // Whoever has most of it is charged its fee.
                let payer = parts
                    .iter()
                    .max_by_key(|(_, part)| part.abs())
                    .and_then(|(strategy, _)| strategy.clone());
                // A fee in the token traded is less of it received.
                let own = f.fee.as_ref().filter(|fee| {
                    let asset = self.dollars.token(&fee.currency);
                    matches!(&held, Held::Token { asset: a, .. } if asset.as_ref() == Some(a))
                });
                for (strategy, part) in parts {
                    let kept = match own {
                        Some(fee) if strategy == payer => part - fee.amount,
                        _ => part,
                    };
                    self.trade(b, strategy.clone(), &terms, kept, unit.clone());
                    // A pair quoted in a token is paid for in that token.
                    if terms.contract == Contract::Spot
                        && let Some(asset) = self.dollars.token(&terms.quote)
                        && let Some(price) = f.price
                    {
                        let rate = self.dollars.of(&terms.quote, b.at_micros);
                        self.token(b, strategy, venue, asset, -part * price, rate);
                    }
                }
                match (own, &f.fee) {
                    (Some(fee), _) => {
                        let dollars = unit.map(|unit| fee.amount * unit);
                        self.cost(b, payer, Some(held), dollars);
                    }
                    (None, Some(fee)) => self.charge(b, payer, Some(held), venue, fee),
                    (None, None) => {
                        self.cost(b, payer, Some(held.clone()), Err(Missing::Fee(held)));
                    }
                }
            }
            Detail::Settlement(s) => {
                let terms = terms(&s.instrument)?;
                if s.quantity.is_zero() {
                    return Ok(());
                }
                let rate = self.dollars.of(&s.cash.currency, b.at_micros);
                let unit = rate.map(|rate| -s.cash.amount * rate / s.quantity);
                let mut left = s.quantity;
                for (strategy, size) in self.sizes(b, &held_by(&terms)) {
                    left += size;
                    self.trade(b, strategy, &terms, -size, unit.clone());
                }
                // What the record does not hold, and the venue settled.
                if !left.is_zero() {
                    self.trade(b, None, &terms, left, unit);
                }
            }
            Detail::Funding(f) => {
                let terms = terms(&f.instrument)?;
                let held = held_by(&terms);
                let rate = self.dollars.of(&f.amount.currency, b.at_micros);
                for (strategy, part) in self.shares(b, &held, f.amount.amount) {
                    let effect = self.effect(strategy.clone(), Some(held.clone()));
                    let dollars = rate.clone().ok().map(|rate| part * rate);
                    effect.funding = effect.funding.zip(dollars).map(|(a, b)| a + b);
                    let line = self.line(b, strategy, Some(held.clone()));
                    line.underlying = Some(terms.underlying.clone());
                    match &rate {
                        Ok(rate) => line.ledger.funding += part * rate,
                        Err(why) => {
                            line.ledger.unknown_costs += 1;
                            line.unknown.push((Spoils::Funding, why.clone()));
                        }
                    }
                }
            }
            Detail::Fee(f) => {
                let Some(id) = &f.instrument else {
                    self.charge(b, None, None, &b.venue, &f.cost);
                    return Ok(());
                };
                let terms = terms(id)?;
                let held = held_by(&terms);
                for (strategy, part) in self.shares(b, &held, f.cost.amount) {
                    let cost = Money::new(part, f.cost.currency.as_str());
                    self.charge(b, strategy.clone(), Some(held.clone()), &id.venue, &cost);
                    let line = self.line(b, strategy, Some(held.clone()));
                    line.underlying = Some(terms.underlying.clone());
                }
            }
            Detail::Transfer(t) => match &t.moved {
                // Dollars moved are no profit, and no holding with a price.
                Moved::Money(m) => {
                    if let Some(asset) = self.dollars.token(&m.currency) {
                        let rate = self.dollars.of(&m.currency, b.at_micros);
                        self.token(b, None, &b.venue, asset, m.amount, rate);
                    }
                }
                Moved::Position {
                    instrument,
                    quantity,
                    price,
                } => {
                    let terms = terms(instrument)?;
                    let unit = self.unit(b, &terms, *price);
                    let owner = self.owners.owner(b, opening(instrument));
                    self.trade(b, owner, &terms, *quantity, unit);
                }
            },
            Detail::OpeningBalance(o) => {
                let terms = terms(&o.instrument)?;
                let unit = self.unit(b, &terms, o.entry);
                let owner = self.owners.owner(b, opening(&o.instrument));
                self.trade(b, owner, &terms, o.quantity, unit);
            }
            // Resolved by `standing`.
            Detail::Correction(_) => {}
        }
        Ok(())
    }
}

impl From<&Unconverted> for Missing {
    fn from(u: &Unconverted) -> Missing {
        let market = u.market.as_deref().map(|m| format!(" on {m}"));
        Missing::Unconverted(format!(
            "{}{}: {}",
            u.kind,
            market.unwrap_or_default(),
            u.why
        ))
    }
}
