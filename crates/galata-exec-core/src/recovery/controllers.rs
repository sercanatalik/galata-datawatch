//! Passive recovery only. No strategy callback or order transport is available here.
use super::{Fact, Inventory, Observation, Snapshot};
use crate::{
    slot::Slot,
    target::Target,
    tracked::{End, State as Tracking, Tracked},
};
use galata_wire::{
    Envelope, Event, Num, Side,
    execution::{Error, Mode, Owner, Permission, Report, Scoped, State},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Executor-owned controller state, including timers and retained orders.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "state",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Controller {
    /// One order.
    Tracked(Tracked),
    /// One side of a quote.
    Slot(Slot),
    /// An exposure target.
    Target(Target),
}

/// Declaration supplied independently of the checkpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// One order.
    Tracked,
    /// Quote direction.
    Slot(Side),
    /// Exposure target.
    Target,
}

/// Independent identity and terms for an active or retained order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildBinding {
    /// Stable execution child identifier.
    pub id: String,
    /// Authoritative venue identifier.
    pub venue_id: String,
    /// Order direction.
    pub side: Side,
    /// Original quantity.
    pub size: Num,
    /// Limit or market pricing.
    pub price: Option<Num>,
    /// Restriction on exposure.
    pub reduce_only: bool,
}

/// Expected child relationships from the authenticated intent records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    /// Permanent number from the trusted strategy registry, absent for clients.
    pub algo_number: Option<u16>,
    /// Controller kind.
    pub kind: Kind,
    /// Client ID to durable child terms, including retained children.
    pub children: BTreeMap<String, ChildBinding>,
}

/// Logical controller ID to verified scope and bindings.
pub type Roster = BTreeMap<String, Scoped<Binding>>;

/// All controllers in an account. Persist only inside the account revision.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Controllers {
    /// Logical controller ID to controller.
    pub entries: BTreeMap<String, Scoped<Controller>>,
    /// Replay prices by order and trade ID.
    #[serde(default)]
    prices: BTreeMap<String, BTreeMap<String, Num>>,
}

impl Controller {
    fn identity(&self) -> (Kind, &crate::orders::Instrument) {
        match self {
            Self::Tracked(t) => (Kind::Tracked, t.instrument()),
            Self::Slot(s) => (Kind::Slot(s.side()), s.instrument()),
            Self::Target(t) => (Kind::Target, t.instrument()),
        }
    }
    fn orders(&self) -> impl Iterator<Item = &Tracked> {
        let (current, kept): (_, &[Tracked]) = match self {
            Self::Tracked(t) => (Some(t), &[]),
            Self::Slot(s) => (s.order(), s.ended()),
            Self::Target(t) => (t.order(), t.ended()),
        };
        current.into_iter().chain(kept)
    }
    fn hear(&mut self, event: &Envelope, at: i64) -> Result<(), Error> {
        // Reject clocks or settings that cannot represent the next retry.
        let (wait, rest) = match self {
            Self::Tracked(_) => (0, 0),
            Self::Slot(s) => (s.settings_mut().wait_micros, 0),
            Self::Target(t) => {
                let settings = t.settings_mut();
                (settings.wait_micros, settings.rest_micros)
            }
        };
        if at < 0 || wait < 0 || rest < 0 || at.checked_add(wait.max(rest)).is_none() {
            return Err(Error::Invalid);
        }
        let heard = match self {
            Self::Tracked(t) => t.on_account(event, at),
            Self::Slot(s) => s.on_account(event, at),
            Self::Target(t) => t.on_account(event, at),
        };
        if !heard.is_mine() {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

impl Snapshot<Controllers> {
    /// Return only normalized child reports belonging to the authenticated owner.
    /// An idle controller has an empty list.
    pub fn controller_reports(&self, owner: &Owner) -> BTreeMap<String, Vec<Scoped<Report>>> {
        let owned: BTreeMap<_, _> = self
            .children
            .values()
            .map(|child| child.report())
            .filter(|r| &r.owner == owner)
            .map(|r| (r.value.client_id.as_str(), r))
            .collect();
        self.managed
            .entries
            .iter()
            .filter(|(_, s)| &s.owner == owner)
            .map(|(key, s)| {
                let reports = s
                    .value
                    .orders()
                    .filter_map(|o| owned.get(o.id()).copied().cloned())
                    .collect();
                (key.clone(), reports)
            })
            .collect()
    }

    // Index by venue ID. Validate the whole roster before allowing the first event.
    fn bindings(&self, roster: &Roster) -> Result<BTreeMap<String, (String, String)>, Error> {
        if roster.len() != self.managed.entries.len() || !self.predecessors.is_empty() {
            return Err(Error::Invalid);
        }
        let mut index = BTreeMap::new();
        let mut claimed = BTreeSet::new();
        let mut clients = BTreeSet::new();
        let mut intents = BTreeSet::new();
        let mut numbers = BTreeMap::new();
        let mut strategies = BTreeMap::new();
        for (key, scope) in &self.managed.entries {
            let expected = roster.get(key).ok_or(Error::Invalid)?;
            let (kind, instrument) = scope.value.identity();
            match (&scope.owner, expected.value.algo_number) {
                (Owner::Strategy(name), Some(number)) if number != 0 => {
                    if numbers.insert(number, name).is_some_and(|old| old != name)
                        || strategies
                            .insert(name, number)
                            .is_some_and(|old| old != number)
                        || expected.value.children.keys().any(|client| {
                            galata_wire::algo_id::AlgoId::decode(client)
                                .is_none_or(|id| id.number != number)
                        })
                    {
                        return Err(Error::Unauthorized);
                    }
                }
                (Owner::Client(_), None) => {}
                _ => return Err(Error::Unauthorized),
            }
            if key.is_empty()
                || scope.logical_id != *key
                || scope.intent_id.is_empty()
                || !intents.insert(&scope.intent_id)
                || matches!(&scope.owner, Owner::Strategy(name) | Owner::Client(name) if name.is_empty())
                || scope.permission != Permission::AllowManaged
                || scope.venue != self.venue
                || scope.alias != self.alias
                || scope.venue != expected.venue
                || scope.alias != expected.alias
                || scope.owner != expected.owner
                || scope.intent_id != expected.intent_id
                || scope.logical_id != expected.logical_id
                || scope.permission != expected.permission
                || scope.ticker != expected.ticker
                || instrument.venue != self.venue.as_str()
                || instrument.ticker != scope.ticker.as_str()
                || kind != expected.value.kind
                || scope.value.orders().count() != expected.value.children.len()
            {
                return Err(Error::Invalid);
            }
            for order in scope.value.orders() {
                let binding = expected
                    .value
                    .children
                    .get(order.id())
                    .ok_or(Error::Invalid)?;
                let child_id = &binding.id;
                let child = self.children.get(child_id).ok_or(Error::Invalid)?;
                let report = child.report();
                let r = &report.value;
                let oid = order
                    .venue_id()
                    .filter(|s| !s.is_empty())
                    .ok_or(Error::Invalid)?;
                let compatible = matches!(
                    (order.state(), &r.state),
                    (Tracking::Open, State::Open | State::Partial)
                        | (Tracking::Ended(End::Cancelled), State::Cancelled)
                        | (Tracking::Ended(End::Filled), State::Filled)
                );
                if !compatible
                    || !clients.insert(order.id())
                    || order.id().is_empty()
                    || child.pending.is_some()
                    || r.child_id != *child_id
                    || binding.venue_id != oid
                    || binding.side != order.side()
                    || binding.size != order.size()
                    || binding.price != order.price()
                    || binding.reduce_only != order.reduce_only()
                    || binding.size <= Num::ZERO
                    || r.filled < Num::ZERO
                    || r.filled > child.total
                    || order.amending().is_some()
                    || order.instrument() != instrument
                    || matches!(kind, Kind::Slot(side) if side != order.side())
                    || self.fill_sides.get(child_id) != Some(&order.side())
                    || report.intent_id != scope.intent_id
                    || report.logical_id != scope.logical_id
                    || report.owner != scope.owner
                    || report.ticker != scope.ticker
                    || report.venue != self.venue
                    || report.alias != self.alias
                    || report.permission != Permission::AllowManaged
                    || r.mode != Mode::Managed
                    || r.client_id != order.id()
                    || r.venue_id.as_deref() != Some(oid)
                    || child.total != order.size()
                    || r.filled != order.filled()
                    || !claimed.insert(child_id)
                    || index
                        .insert(oid.to_owned(), (key.clone(), child_id.clone()))
                        .is_some()
                {
                    return Err(Error::Invalid);
                }
            }
        }
        if clients.iter().any(|client| {
            index
                .get(*client)
                .is_some_and(|(_, id)| self.children[id].report().value.client_id != *client)
        }) || claimed.len() != self.children.len()
        {
            return Err(Error::Invalid);
        }
        Ok(index)
    }

    /// Replay ordered, authoritative frames and compare the resulting projection.
    /// The consumed candidate cannot escape on a failed check.
    pub fn restore_controllers(
        mut self,
        inventory: &Inventory<Roster>,
        frames: &[Envelope],
    ) -> Result<Self, Error> {
        if self.venue != inventory.venue || self.alias != inventory.alias {
            return Err(Error::Invalid);
        }
        let index = self.bindings(&inventory.managed)?;
        for frame in frames {
            if frame.venue() != Some(&self.venue) || frame.account() != Some(&self.alias) {
                return Err(Error::Invalid);
            }
            let at = frame.at_micros.unwrap_or(frame.recv_micros);
            let (oid, market, side, fact) = match &frame.event {
                Event::Fill(f)
                    if f.instrument_venue.is_none()
                        && f.dex.is_none()
                        && f.twap_id.is_none()
                        && f.price > Num::ZERO =>
                {
                    let prices = self.managed.prices.entry(f.order_id.clone()).or_default();
                    if prices
                        .insert(f.trade_id.clone(), f.price)
                        .is_some_and(|p| p != f.price)
                    {
                        return Err(Error::Invalid);
                    }
                    (
                        &f.order_id,
                        &f.market,
                        f.side,
                        Some(Fact::Trade(f.trade_id.clone(), f.side, f.size)),
                    )
                }
                Event::OrderUpdate(o) if o.instrument_venue.is_none() && o.dex.is_none() => {
                    let fact = match o.status.as_deref() {
                        Some("cancelled" | "canceled") => Some(Fact::Cancelled),
                        Some("filled") => None,
                        _ => return Err(Error::Invalid),
                    };
                    (&o.order_id, &o.market, o.side, fact)
                }
                _ => return Err(Error::Invalid),
            };
            let (key, id) = index.get(oid).ok_or(Error::Invalid)?;
            let child = &self.children[id];
            let r = child.report();
            if market != r.ticker.as_str()
                || self.fill_sides.get(id) != Some(&side)
                || matches!(&frame.event, Event::OrderUpdate(o)
                    if o.client_id.as_ref().is_some_and(|c| c != &r.value.client_id))
            {
                return Err(Error::Invalid);
            }
            if let Some(fact) = fact {
                let old = r.value.clone();
                let observation = Observation {
                    venue: self.venue.clone(),
                    alias: self.alias.clone(),
                    ticker: r.ticker.clone(),
                    client: old.client_id.clone(),
                    order: oid.clone(),
                    at: at / 1000,
                    fact,
                };
                self = self.observe([observation])?;
                if self.children[id].report().value == old {
                    continue;
                }
            } else if r.value.state != State::Filled {
                return Err(Error::Invalid);
            }
            let tracked = self.managed.entries[key]
                .value
                .orders()
                .find(|o| o.venue_id() == Some(oid))
                .ok_or(Error::Invalid)?;
            if let Event::Fill(f) = &frame.event {
                let cost = f.size.checked_mul(f.price).ok_or(Error::Invalid)?;
                tracked.cost().checked_add(cost).ok_or(Error::Invalid)?;
            } else if tracked.ended() == Some(End::Filled) {
                continue;
            }
            self.managed
                .entries
                .get_mut(key)
                .ok_or(Error::Invalid)?
                .value
                .hear(frame, at)?;
        }
        self.bindings(&inventory.managed)?;
        if !self.reconciled(&inventory.positions, &inventory.open) {
            return Err(Error::Invalid);
        }
        Ok(self)
    }
}
