//! What an account held before its record begins.

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::booking::{Booking, Contract, Detail, InstrumentId, Moved, OpeningBalance};
use galata_wire::snapshot::Held;
use galata_wire::{Account, Kind, Num, Venue};

use super::{Converted, Reference, standing};
use crate::assets::{self, Assets};

/// What an account holds of one instrument now, as its venue states it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holding {
    /// What. For spot, any pair of the token held.
    pub instrument: InstrumentId,
    /// Signed.
    pub quantity: Num,
    /// The average entry of what was held at the start, where one is known.
    pub entry: Option<Num>,
}

/// An account's opening balances.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Openings {
    /// One an instrument, just before the start.
    pub bookings: Vec<Booking>,
    /// Instruments whose opening is not known, because an event that may have
    /// changed what is held was not converted.
    pub unknown: BTreeSet<InstrumentId>,
}

/// **An account's opening balances**: for each instrument, what is held now
/// less every change since `start`. An entry that is not known stays unknown.
///
/// `converted` is the account's whole record since `start`. A real account's:
/// a paper account opens flat, with its epoch's cash.
pub fn openings(
    (venue, account): (&Venue, &Account),
    holdings: &[Holding],
    converted: &Converted,
    reference: &Reference,
    assets: &Assets,
    start: i64,
) -> Openings {
    let token = |currency: &str| match assets.kind(currency) {
        assets::Kind::Factor(asset) => Some(Held::Token {
            venue: venue.clone(),
            asset,
        }),
        assets::Kind::Stablecoin => None,
    };
    let ours = |b: &&Booking| b.venue == *venue && b.account == *account && b.at_micros >= start;
    let standing = standing(converted.bookings.iter().filter(ours));

    let mut out = Openings::default();
    // By holding: what names it, how it changed, what is held and its entry.
    let mut names: BTreeMap<Held, InstrumentId> = BTreeMap::new();
    let mut opening: BTreeMap<Held, Num> = BTreeMap::new();
    let mut entries: BTreeMap<Held, Num> = BTreeMap::new();
    for h in holdings {
        let Ok(key) = reference.held(&h.instrument) else {
            out.unknown.insert(h.instrument.clone());
            continue;
        };
        names
            .entry(key.clone())
            .or_insert_with(|| h.instrument.clone());
        *opening.entry(key.clone()).or_default() += h.quantity;
        if let Some(entry) = h.entry {
            entries.insert(key, entry);
        }
    }
    for (_, detail) in &standing {
        let (instrument, quantity) = match detail {
            Detail::Fill(f) => (Some(&f.instrument), f.quantity),
            Detail::Settlement(s) => (Some(&s.instrument), s.quantity),
            Detail::Transfer(t) => match &t.moved {
                Moved::Position {
                    instrument,
                    quantity,
                    ..
                } => (Some(instrument), *quantity),
                Moved::Money(m) => {
                    if let Some(key) = token(&m.currency) {
                        *opening.entry(key).or_default() -= m.amount;
                    }
                    continue;
                }
            },
            _ => (None, Num::ZERO),
        };
        if let Some(id) = instrument {
            let Ok(key) = reference.held(id) else {
                out.unknown.insert(id.clone());
                continue;
            };
            names.entry(key.clone()).or_insert_with(|| id.clone());
            *opening.entry(key).or_default() -= quantity;
        }
        // A pair quoted in a token spends or receives that token.
        if let Detail::Fill(f) = detail
            && let Ok(terms) = reference.of(&f.instrument)
            && terms.contract == Contract::Spot
            && let (Some(key), Some(price)) = (token(&terms.quote), f.price)
        {
            *opening.entry(key).or_default() += f.quantity * price;
        }
        // A fee in a token leaves less of it.
        let fee = match detail {
            Detail::Fill(f) => f.fee.as_ref(),
            Detail::Fee(f) => Some(&f.cost),
            _ => None,
        };
        if let Some((key, fee)) = fee.and_then(|m| Some((token(&m.currency)?, m.amount))) {
            *opening.entry(key).or_default() += fee;
        }
    }

    // An event not converted may have moved a holding: the one it names, any
    // token where a name may be a pair's, or all of them.
    let clouded = |key: &Held, id: &InstrumentId| {
        converted
            .unconverted
            .iter()
            .filter(|u| u.venue.as_ref().is_none_or(|v| v == venue))
            .filter(|u| u.account.as_ref().is_none_or(|a| a == account))
            .filter(|u| u.at_micros.is_none_or(|at| at >= start))
            .any(|u| match u.kind {
                Kind::FundingPayments => false,
                Kind::Fills => {
                    matches!(key, Held::Token { .. }) || u.market.as_deref() == Some(&id.market)
                }
                Kind::LedgerUpdates => matches!(key, Held::Token { .. }),
                _ => true,
            })
    };
    for (key, id) in names {
        if clouded(&key, &id) {
            out.unknown.insert(id);
            continue;
        }
        let quantity = opening.get(&key).copied().unwrap_or_default().normalize();
        if quantity.is_zero() {
            continue;
        }
        out.bookings.push(Booking {
            venue: venue.clone(),
            account: account.clone(),
            epoch: None,
            // Before every event of the record.
            at_micros: start - 1,
            recv_micros: start - 1,
            detail: Detail::OpeningBalance(OpeningBalance {
                instrument: id,
                quantity,
                entry: entries.get(&key).copied(),
            }),
        });
    }
    out
}
