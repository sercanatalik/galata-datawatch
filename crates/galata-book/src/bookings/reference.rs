//! What each instrument is, from what the venues list.

use std::collections::BTreeMap;

use galata_wire::booking::{Contract, InstrumentId, OptionTerms, Right, Terms};
use galata_wire::watchlist::{Listing, SpotListing};
use galata_wire::{Address, Envelope, Event, Instrument, Num, Ticker, Venue};

use super::venues;
use crate::assets::{Assets, Kind};

/// An instrument as an event names it: venue, dex, market.
type Name = (Venue, Option<String>, String);

/// **The terms of every instrument the venues list**, by the names events use.
///
/// Built from each venue's whole listing, not from what is captured: an
/// account also trades instruments the deployment does not watch.
#[derive(Debug, Clone, Default)]
pub struct Reference {
    /// The terms, or why this instrument has none.
    by_name: BTreeMap<Name, (i64, Result<Terms, String>)>,
    // Whole-market listings are a fallback. Their refresh time must never
    // outrank an explicit instrument statement (including a refusal).
    listed: BTreeMap<Name, (i64, Result<Terms, String>)>,
    by_ticker: BTreeMap<(Venue, Ticker), InstrumentId>,
}

impl Reference {
    /// Take a venue's statement of an instrument. The newest of several
    /// stands; any other event is not reference data and is ignored.
    pub fn instrument(&mut self, envelope: &Envelope) {
        let (Address::Venue { venue, ticker }, Event::Instrument(stated)) =
            (&envelope.address, &envelope.event)
        else {
            return;
        };
        // The venue's own name, which events carry with its dex taken off.
        let market = stated
            .venue_symbol
            .as_deref()
            .map(|name| match &stated.dex {
                Some(dex) => name
                    .strip_prefix(dex.as_str())
                    .and_then(|rest| rest.strip_prefix(':'))
                    .unwrap_or(name),
                None => name,
            })
            .unwrap_or(ticker.as_str());
        let id = InstrumentId::new(venue.clone(), stated.dex.clone(), market);
        let terms = terms_of(stated, id.clone());
        // A paper row names an instrument by galata's ticker.
        for name in [market, ticker.as_str()] {
            self.insert(
                (venue.clone(), stated.dex.clone(), name.to_string()),
                stated.observed_at,
                terms.clone(),
            );
        }
        self.by_ticker.insert((venue.clone(), ticker.clone()), id);
    }

    /// Take a venue's spot pairs. A pair's underlying is its base through the
    /// asset aliases, so `UBTC` is a holding of `BTC`.
    pub fn spot_pairs(&mut self, listing: &SpotListing, assets: &Assets) {
        let Ok(venue) = Venue::new(listing.venue.as_str()) else {
            return;
        };
        for pair in &listing.pairs {
            let underlying = match assets.kind(&pair.base) {
                Kind::Factor(name) => name,
                Kind::Stablecoin => pair.base.clone(),
            };
            let terms = Terms {
                instrument: InstrumentId::new(venue.clone(), None, pair.name.as_str()),
                contract: Contract::Spot,
                underlying,
                quote: pair.quote.clone(),
                settlement: pair.quote.clone(),
                multiplier: Num::ONE,
            };
            self.insert(
                (venue.clone(), None, pair.name.clone()),
                listing.read_at_micros,
                Ok(terms),
            );
        }
    }

    /// Take a venue's listing of a dex: every perpetual on it, captured or
    /// not. What an instrument stated of itself is kept.
    pub fn listing(&mut self, listing: &Listing) {
        let Ok(venue) = Venue::new(listing.venue.as_str()) else {
            return;
        };
        for listed in &listing.instruments {
            if listed.contract != galata_wire::watchlist::Contract::Perpetual {
                continue;
            }
            let id = InstrumentId::new(venue.clone(), listing.dex.clone(), &*listed.ticker);
            let name = (venue.clone(), listing.dex.clone(), listed.ticker.clone());
            let terms = match &listing.quote {
                Some(quote) => Ok(Terms {
                    instrument: id.clone(),
                    contract: Contract::Perpetual,
                    underlying: listed.ticker.clone(),
                    quote: quote.clone(),
                    settlement: venues::settlement_currency(&venue, quote),
                    multiplier: Num::ONE,
                }),
                None => Err("its venue's listing states no currency for it".into()),
            };
            if self
                .listed
                .get(&name)
                .is_none_or(|(at, _)| *at <= listing.read_at_micros)
            {
                self.listed.insert(name, (listing.read_at_micros, terms));
            }
            if let Ok(ticker) = Ticker::new(&listed.ticker) {
                self.by_ticker.entry((venue.clone(), ticker)).or_insert(id);
            }
        }
    }

    /// Take terms a converter states for itself.
    pub fn terms(&mut self, terms: Terms) {
        let id = &terms.instrument;
        let name = (id.venue.clone(), id.dex.clone(), id.market.clone());
        self.insert(name, i64::MAX, Ok(terms));
    }

    fn insert(&mut self, name: Name, at: i64, terms: Result<Terms, String>) {
        if self.by_name.get(&name).is_none_or(|(held, _)| *held <= at) {
            self.by_name.insert(name, (at, terms));
        }
    }

    /// What an instrument is, or why that is not known.
    pub fn get(&self, venue: &Venue, dex: Option<&str>, market: &str) -> Result<Terms, String> {
        if let Some(terms) = venues::spot_only(venue, market) {
            return Ok(terms);
        }
        let name = (venue.clone(), dex.map(str::to_string), market.to_string());
        match self.by_name.get(&name).or_else(|| self.listed.get(&name)) {
            Some((_, terms)) => terms.clone(),
            None => Err(format!("no reference data is held for it on {venue}")),
        }
    }

    /// What a named instrument is.
    pub fn of(&self, id: &InstrumentId) -> Result<Terms, String> {
        self.get(&id.venue, id.dex.as_deref(), &id.market)
    }

    /// The instrument market data under this ticker is about.
    pub fn by_ticker(&self, venue: &Venue, ticker: &Ticker) -> Option<&InstrumentId> {
        self.by_ticker.get(&(venue.clone(), ticker.clone()))
    }
}

fn terms_of(stated: &Instrument, instrument: InstrumentId) -> Result<Terms, String> {
    let contract = match stated.contract_type.as_str() {
        "perp" => Contract::Perpetual,
        "spot" => Contract::Spot,
        "option" => {
            let right = match stated.right.as_deref() {
                Some("call") => Right::Call,
                Some("put") => Right::Put,
                _ => return Err("its reference data states neither call nor put".into()),
            };
            Contract::Option(OptionTerms {
                strike: stated.strike.ok_or("its reference data states no strike")?,
                right,
                expiry_micros: stated
                    .expiry_micros
                    .ok_or("its reference data states no expiry")?,
            })
        }
        other => {
            return Err(format!(
                "its reference data calls it {other:?}, which is not booked"
            ));
        }
    };
    // One wherever a venue's recorded cash could test it
    // (`design/measured.md`, 2026-12-23); any other is not verified.
    if stated.ui_multiplier.is_some_and(|m| m != Num::ONE) {
        return Err("its multiplier is not one, and has not been verified".into());
    }
    Ok(Terms {
        settlement: venues::settlement_currency(&instrument.venue, &stated.quote),
        instrument,
        contract,
        underlying: stated.base.clone(),
        quote: stated.quote.clone(),
        multiplier: Num::ONE,
    })
}
