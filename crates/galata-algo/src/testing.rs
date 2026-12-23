//! What the order-handling modules' tests share: a context to send through,
//! and account events as the bus carries them.

use std::collections::BTreeMap;
use std::str::FromStr;

use galata_wire::{Account, Envelope, Event, Num, Venue};
use serde_json::json;

use crate::algo::{Ctx, Instrument, Intent, ListedOption, RecordLimits, Scope, StatedFunding};
use crate::ids::Ids;

pub(crate) const SEC: i64 = 1_000_000;

pub(crate) fn n(s: &str) -> Num {
    Num::from_str(s).unwrap()
}

pub(crate) fn terms(tick: &str, lot: &str, min: &str) -> galata_wire::Instrument {
    serde_json::from_value(json!({
        "tick_size": tick, "lot_size": lot, "min_size": min,
        "contract_type": "perp", "base": "X", "quote": "USDC",
        "hours": "continuous", "active": true, "observed_at": 1,
    }))
    .unwrap()
}

pub(crate) fn instrument() -> Instrument {
    Instrument::new("hyperliquid", "X")
}

/// Everything a [`Ctx`] borrows, and every intent sent through one.
pub(crate) struct Rig {
    registry: crate::managed::Registry,
    ids: Ids,
    chain_options: BTreeMap<(String, String), Vec<ListedOption>>,
    terms: BTreeMap<Instrument, galata_wire::Instrument>,
    declared: Vec<Instrument>,
    pub(crate) funding: BTreeMap<Instrument, StatedFunding>,
    counts: BTreeMap<String, u64>,
    scope: Scope,
    values: galata_wire::params::Values,
    pub(crate) limits: Option<RecordLimits>,
    pub(crate) paused: bool,
    pub(crate) now: i64,
    /// Every intent sent, in order.
    pub(crate) sent: Vec<Intent>,
}

impl Rig {
    /// A rig whose one instrument has a tick of 0.1 and a step of 0.1.
    pub(crate) fn new() -> Rig {
        Rig::with(terms("0.1", "0.1", "0.1"))
    }

    pub(crate) fn with(terms: galata_wire::Instrument) -> Rig {
        Rig {
            registry: Default::default(),
            ids: Ids::new("a1", 1_795_900_000_000_000).unwrap(),
            chain_options: BTreeMap::new(),
            terms: BTreeMap::from([(instrument(), terms)]),
            declared: vec![instrument()],
            funding: BTreeMap::new(),
            counts: BTreeMap::new(),
            scope: Scope::new([instrument()]),
            values: BTreeMap::new(),
            limits: None,
            paused: false,
            now: 1_000 * SEC,
            sent: Vec::new(),
        }
    }

    /// Run `f` with a context at the rig's time; what it sent, also kept.
    pub(crate) fn run<T>(&mut self, f: impl FnOnce(&mut Ctx) -> T) -> (T, Vec<Intent>) {
        let mut ctx = Ctx {
            registry: &mut self.registry,
            now_micros: self.now,
            ids: &mut self.ids,
            intents: Vec::new(),
            follows: Vec::new(),
            chain_options: &self.chain_options,
            terms: &self.terms,
            declared: &self.declared,
            funding: &self.funding,
            limits: self.limits.as_ref(),
            paused: self.paused,
            counts: &mut self.counts,
            scope: &self.scope,
            params: crate::algo::Params {
                declared: &[],
                live: None,
                at_start: &self.values,
            },
        };
        let out = f(&mut ctx);
        let intents = ctx.intents;
        self.sent.extend(intents.iter().cloned());
        (out, intents)
    }

    /// Move the time on.
    pub(crate) fn after(&mut self, seconds: i64) {
        self.now += seconds * SEC;
    }
}

fn account(event: Event) -> Envelope {
    Envelope::for_account(
        Venue::new("paper").unwrap(),
        Account::new("a1").unwrap(),
        Some(1),
        1,
        event,
    )
}

/// A fill naming `order_id`.
pub(crate) fn fill(order_id: &str, side: &str, price: &str, size: &str) -> Envelope {
    account(Event::Fill(
        serde_json::from_value(json!({
            "instrument_venue": "hyperliquid", "market": "X", "side": side,
            "price": price, "size": size, "order_id": order_id,
            "trade_id": format!("{order_id}-{size}-{price}"),
        }))
        .unwrap(),
    ))
}

/// An order update as paper tells it: the venue's id is the client's.
pub(crate) fn update(id: &str, status: &str) -> Envelope {
    named(id, id, status)
}

/// An order update as a real account's runner tells it: the algo's own id,
/// and the venue's order id, which its fills bear.
pub(crate) fn named(id: &str, venue_id: &str, status: &str) -> Envelope {
    account(Event::OrderUpdate(
        serde_json::from_value(json!({
            "instrument_venue": "hyperliquid", "market": "X", "side": "bid",
            "order_id": venue_id, "client_id": id, "order_type": "limit", "status": status,
        }))
        .unwrap(),
    ))
}

/// An order update stating a price.
pub(crate) fn priced(id: &str, status: &str, price: &str) -> Envelope {
    account(Event::OrderUpdate(
        serde_json::from_value(json!({
            "instrument_venue": "hyperliquid", "market": "X", "side": "bid",
            "order_id": id, "client_id": id, "order_type": "limit", "status": status,
            "limit_price": price,
        }))
        .unwrap(),
    ))
}

/// An open order as a start's book holds it.
pub(crate) fn resting(
    id: &str,
    side: &str,
    price: &str,
    size: &str,
    remaining: &str,
) -> galata_wire::Order {
    serde_json::from_value(json!({
        "instrument_venue": "hyperliquid", "market": "X", "side": side,
        "order_id": format!("v-{id}"), "client_id": id, "order_type": "limit",
        "status": "open", "limit_price": price, "size": size, "remaining": remaining,
    }))
    .unwrap()
}

/// The client ids of the orders placed among `intents`.
pub(crate) fn placed(intents: &[Intent]) -> Vec<&crate::algo::Order> {
    intents
        .iter()
        .filter_map(|i| match i {
            Intent::Place { order, .. } => Some(order),
            _ => None,
        })
        .collect()
}

/// The ids cancelled among `intents`.
pub(crate) fn cancelled(intents: &[Intent]) -> Vec<&str> {
    intents
        .iter()
        .filter_map(|i| match i {
            Intent::Cancel { client_order_id } => Some(client_order_id.as_str()),
            _ => None,
        })
        .collect()
}
