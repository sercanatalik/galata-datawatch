//! A book between two times, for a calculator that knows no venue.

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::booking::{Booking, Detail, InstrumentId, Moved};
use galata_wire::snapshot::{
    Booked, Difference, Held, Lacking, Missing, Position, Price, SNAPSHOT_VERSION, Snapshot,
};
use galata_wire::{Account, Envelope, Event, Num, Venue};

use super::positions::books_and_effects;
use super::{Books, Converted, Dollars, Holding, Openings, Owners, Prices, Reference};

/// Something an account holds that galata does not measure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unmeasured {
    /// The account's venue.
    pub venue: Venue,
    /// The account.
    pub account: Account,
    /// What, in words.
    pub what: String,
}

/// **What each account had borrowed at a moment**, from its newest statement
/// received by then.
pub fn borrows<'a>(events: impl IntoIterator<Item = &'a Envelope>, at: i64) -> Vec<Unmeasured> {
    // Every read states a health, whether or not anything is borrowed, so
    // the newest read is known even when it lists nothing.
    let mut newest: BTreeMap<(&Venue, &Account), (i64, Vec<Unmeasured>)> = BTreeMap::new();
    for e in events {
        let borrowed = match &e.event {
            Event::LendHealth(_) => None,
            Event::BorrowLend(b) => Some(b).filter(|b| {
                let some = |n: Option<Num>| n.is_some_and(|n| !n.is_zero());
                some(b.borrow_value) || some(b.borrow_basis)
            }),
            _ => continue,
        };
        let Some((venue, account)) = e.venue().zip(e.account()) else {
            continue;
        };
        if e.recv_micros > at {
            continue;
        }
        let read = newest
            .entry((venue, account))
            .or_insert((e.recv_micros, Vec::new()));
        if e.recv_micros > read.0 {
            *read = (e.recv_micros, Vec::new());
        }
        if let Some(b) = borrowed
            && e.recv_micros == read.0
        {
            let token = b.token.clone();
            let token = token.unwrap_or_else(|| format!("token {}", b.token_index));
            let what = Unmeasured {
                venue: venue.clone(),
                account: account.clone(),
                what: format!("{token} borrowed"),
            };
            if !read.1.contains(&what) {
                read.1.push(what);
            }
        }
    }
    newest.into_values().flat_map(|(_, what)| what).collect()
}

/// What a snapshot is made of.
#[derive(Debug, Clone, Copy)]
pub struct Window<'a> {
    /// The window's start, in it.
    pub from_micros: i64,
    /// Its end, not in it.
    pub to_micros: i64,
    /// The accounts' whole record, converted. Of a paper account, one epoch.
    pub converted: &'a Converted,
    /// Each real account's opening balances.
    pub openings: &'a [((&'a Venue, &'a Account), &'a Openings)],
    /// Which strategy owns what.
    pub owners: &'a Owners,
    /// What instruments are.
    pub reference: &'a Reference,
    /// What currencies are worth.
    pub dollars: Dollars<'a>,
    /// What each account's venue says it holds at the end: **all of it**, so
    /// a holding calculated and not listed is a difference. An account not
    /// here is not compared.
    pub stated: &'a [((&'a Venue, &'a Account), &'a [Holding])],
    /// What is held and not measured: see [`borrows`].
    pub unmeasured: &'a [Unmeasured],
}

/// A paper account's record holds more than one epoch. What one held is gone
/// at its reset, with no booking that closes it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}/{1} has more than one epoch: give a snapshot one of them")]
pub struct MixedEpochs(pub Venue, pub Account);

/// **The snapshot of a window**, priced at each end by `prices`.
pub fn snapshot(
    window: Window<'_>,
    prices: impl Fn(&Books) -> Prices,
) -> Result<Snapshot, MixedEpochs> {
    let Window {
        from_micros,
        to_micros,
        reference,
        ..
    } = window;
    let opened = window.openings.iter().flat_map(|(_, o)| &o.bookings);
    let bookings: Vec<Booking> = opened.chain(&window.converted.bookings).cloned().collect();
    let mut epochs = BTreeMap::new();
    for b in &bookings {
        let first = epochs.entry((&b.venue, &b.account)).or_insert(b.epoch);
        if *first != b.epoch {
            return Err(MixedEpochs(b.venue.clone(), b.account.clone()));
        }
    }

    let mut within = Vec::new();
    let mut ends = books_and_effects(
        &bookings,
        window.owners,
        reference,
        window.dollars,
        &[from_micros, to_micros],
        |b, detail, effects| {
            if b.at_micros >= from_micros {
                let booking = Booking {
                    detail: detail.clone(),
                    ..b.clone()
                };
                within.push(Booked { booking, effects });
            }
        },
    )
    .into_iter();
    let (open, close) = (
        ends.next().unwrap_or_default(),
        ends.next().unwrap_or_default(),
    );
    let (open_prices, close_prices) = (prices(&open), prices(&close));

    let mut missing: BTreeSet<Lacking> = BTreeSet::new();
    let mut lacks = |venue: Option<&Venue>, account: Option<&Account>, what: Missing| {
        missing.insert(Lacking {
            venue: venue.cloned(),
            account: account.cloned(),
            what,
        });
    };
    for (books, prices) in [(&open, &open_prices), (&close, &close_prices)] {
        for (key, line) in &books.lines {
            if let Err(why) = prices.value(key.held.as_ref(), line) {
                lacks(Some(&key.venue), Some(&key.account), why);
            }
        }
    }
    for (key, line) in &close.lines {
        let known_before = open.lines.get(key).map_or(0, |was| was.unknown.len());
        for (_, why) in &line.unknown[known_before..] {
            lacks(Some(&key.venue), Some(&key.account), why.clone());
        }
    }
    for u in &window.converted.unconverted {
        // One with no stated time may be in any window.
        if u.at_micros
            .is_none_or(|at| (from_micros..to_micros).contains(&at))
        {
            lacks(u.venue.as_ref(), u.account.as_ref(), u.into());
        }
    }
    for ((venue, account), openings) in window.openings {
        for id in &openings.unknown {
            lacks(Some(venue), Some(account), Missing::Opening(id.clone()));
        }
    }
    for u in window.unmeasured {
        let what = Missing::Unmeasured(u.what.clone());
        lacks(Some(&u.venue), Some(&u.account), what);
    }

    let mut differences = Vec::new();
    for ((venue, account), holdings) in window.stated {
        // Calculated, and stated.
        let mut both: BTreeMap<Held, (Num, Num)> = BTreeMap::new();
        let ours = |k: &super::LineKey| k.venue == **venue && k.account == **account;
        for (key, line) in close.lines.iter().filter(|(k, _)| ours(k)) {
            if let Some(held) = &key.held {
                both.entry(held.clone()).or_default().0 += line.ledger.size;
            }
        }
        for h in *holdings {
            match reference.held(&h.instrument) {
                Ok(held) => both.entry(held).or_default().1 += h.quantity,
                Err(_) => lacks(
                    Some(venue),
                    Some(account),
                    Missing::Terms(h.instrument.clone()),
                ),
            }
        }
        let differ = both
            .into_iter()
            .filter(|(_, (ours, theirs))| ours != theirs);
        differences.extend(differ.map(|(held, (calculated, stated))| Difference {
            venue: (*venue).clone(),
            account: (*account).clone(),
            held,
            calculated: calculated.normalize(),
            stated: stated.normalize(),
            difference: (stated - calculated).normalize(),
        }));
    }

    let (opening, closing) = (positions(&open), positions(&close));
    let priced = |positions: &[Position], prices: &Prices| -> Vec<Price> {
        let held: BTreeSet<&Held> = positions.iter().map(|p| &p.held).collect();
        held.into_iter().filter_map(|h| prices.stated(h)).collect()
    };
    let opening_prices = priced(&opening, &open_prices);
    let closing_prices = priced(&closing, &close_prices);

    // Whatever is named anywhere: held at an end, booked, or priced by.
    let mut named: BTreeSet<&InstrumentId> = BTreeSet::new();
    for books in [&open, &close] {
        let held = books.lines.values().filter(|l| !l.ledger.size.is_zero());
        named.extend(held.flat_map(|l| &l.instruments));
    }
    named.extend(within.iter().filter_map(|b| instrument(&b.booking.detail)));
    let prices = opening_prices.iter().chain(&closing_prices);
    named.extend(prices.map(|p| &p.instrument));
    let terms = named
        .into_iter()
        .filter_map(|id| reference.of(id).ok())
        .collect();

    Ok(Snapshot {
        version: SNAPSHOT_VERSION,
        from_micros,
        to_micros,
        opening,
        closing,
        bookings: within,
        terms,
        opening_prices,
        closing_prices,
        differences,
        missing: missing.into_iter().collect(),
    })
}

fn positions(books: &Books) -> Vec<Position> {
    let held = books.lines.iter().filter(|(_, l)| !l.ledger.size.is_zero());
    held.filter_map(|(key, line)| {
        Some(Position {
            venue: key.venue.clone(),
            account: key.account.clone(),
            epoch: key.epoch,
            strategy: key.strategy.clone(),
            held: key.held.clone()?,
            quantity: line.ledger.size,
            entry_usd: (!line.ledger.entry_unknown).then_some(line.ledger.entry),
        })
    })
    .collect()
}

fn instrument(detail: &Detail) -> Option<&InstrumentId> {
    match detail {
        Detail::Fill(f) => Some(&f.instrument),
        Detail::Funding(f) => Some(&f.instrument),
        Detail::Fee(f) => f.instrument.as_ref(),
        Detail::Settlement(s) => Some(&s.instrument),
        Detail::OpeningBalance(o) => Some(&o.instrument),
        Detail::Transfer(t) => match &t.moved {
            Moved::Position { instrument, .. } => Some(instrument),
            Moved::Money(_) => None,
        },
        Detail::Correction(c) => c.revised.as_deref().and_then(instrument),
    }
}
