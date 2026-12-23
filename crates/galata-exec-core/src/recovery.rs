//! Persist the complete account decision before forwarding its effects.
use super::*;
use galata_wire::{Account, Venue};
use std::collections::BTreeSet;

/// Durable state for one isolated writer. Generic state holds managed relationships.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Snapshot<T> {
    /// Bound venue.
    pub venue: Venue,
    /// Bound account.
    pub alias: Account,
    /// Position projection indexed by instrument.
    pub positions: BTreeMap<String, Num>,
    /// Strategy-independent managed state.
    pub managed: T,
    children: BTreeMap<String, Child>,
    #[serde(default)]
    fill_sides: BTreeMap<String, galata_wire::Side>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    predecessors: BTreeMap<String, String>,
    #[serde(default)]
    renewal_race: bool,
    outbox: BTreeMap<String, (u64, Operation)>,
}
impl<T> Snapshot<T> {
    /// Start only for a freshly reconciled account.
    pub fn new(venue: Venue, alias: Account, managed: T) -> Self {
        Self {
            venue,
            alias,
            managed,
            positions: BTreeMap::new(),
            children: BTreeMap::new(),
            fill_sides: BTreeMap::new(),
            predecessors: BTreeMap::new(),
            renewal_race: false,
            outbox: BTreeMap::new(),
        }
    }
    /// A reconnecting owner observes the original order instead of reissuing.
    pub fn child(&self, id: &str) -> Option<&Child> {
        self.children.get(id)
    }
    /// Reserve all identifiers together. Only one initial child per logical order.
    pub fn reserve(&mut self, c: Child) -> Result<(), Error> {
        let r = c.report();
        if r.venue != self.venue
            || r.alias != self.alias
            || c.revision != 0
            || self.children.values().any(|x| {
                let a = x.report();
                a.intent_id == r.intent_id
                    || a.logical_id == r.logical_id
                    || a.value.child_id == r.value.child_id
                    || a.value.client_id == r.value.client_id
            })
        {
            return Err(Error::Invalid);
        }
        self.children.insert(r.value.child_id.clone(), c);
        Ok(())
    }
    /// Stage a decision. A send is ambiguous from the instant the CAS succeeds.
    pub fn stage(&mut self, id: &str, at: i64, event: Event) -> Result<Effect, Error> {
        let c = self.children.get_mut(id).ok_or(Error::Invalid)?;
        let effect = c.apply(at, event)?;
        if let Effect::Send(v, op) = &effect {
            self.outbox.insert(id.into(), (*v, op.clone()));
        }
        if c.pending.is_none() {
            self.outbox.remove(id);
        }
        Ok(effect)
    }
    /// Compare a complete venue read, including surviving protection. Absence
    /// alone cannot distinguish fills, startup cancels and lost requests.
    pub fn reconciled(
        &self,
        positions: &BTreeMap<String, Num>,
        open: &BTreeSet<(String, String)>,
    ) -> bool {
        if self.renewal_race || positions != &self.positions || !self.outbox.is_empty() {
            return false;
        }
        let mut expected = BTreeSet::new();
        for c in self.children.values() {
            let r = &c.report.value;
            match r.state {
                State::Unknown => return false,
                State::Pending if c.revision != 0 => return false,
                State::Open | State::Partial => {
                    let Some(venue_id) = r.venue_id.clone() else {
                        return false;
                    };
                    expected.insert((r.client_id.clone(), venue_id));
                }
                _ => {}
            }
        }
        &expected == open
    }
}

/// One complete read for a handover. The observer must supply the full
/// protection inventory, including trigger parameters and schedule ownership.
#[derive(Debug, PartialEq, Eq)]
pub struct Inventory<T> {
    /// Venue read from the account session.
    pub venue: Venue,
    /// Account read from the account session.
    pub alias: Account,
    /// Position by instrument.
    pub positions: BTreeMap<String, Num>,
    /// Client and venue identifiers of all working orders.
    pub open: BTreeSet<(String, String)>,
    /// Independently reconstructed protection and schedules.
    pub managed: T,
}

impl<T: PartialEq> Snapshot<T> {
    /// Fail closed on a missing read, pending submission, unknown outcome,
    /// extra venue order, position drift or changed protection.
    pub fn ready_for_handover(&self, read: Option<&Inventory<T>>) -> bool {
        read.is_some_and(|i| {
            i.venue == self.venue
                && i.alias == self.alias
                && i.managed == self.managed
                && self.reconciled(&i.positions, &i.open)
                && self
                    .children
                    .values()
                    .all(|c| c.report.value.state != State::Pending)
        })
    }
}

/// Account-scoped venue evidence, supplied in journal order by a fenced reader.
pub struct Observation {
    /// Venue that supplied this observation.
    pub venue: Venue,
    /// Source account.
    pub alias: Account,
    /// Instrument named by the venue.
    pub ticker: galata_wire::Ticker,
    /// Client order identifier.
    pub client: String,
    /// Venue order identifier.
    pub order: String,
    /// Event time.
    pub at: i64,
    /// Authoritative evidence. Absence from a list is insufficient.
    pub fact: Fact,
}

/// No local requests or inferred outcomes are permitted during replay.
pub enum Fact {
    /// Confirmation of the original placement, with its revision.
    Placed(u64),
    /// Definitive result for a same-ID size change. Renewals use confirm_renewal.
    Amendment {
        /// Outstanding request revision.
        revision: u64,
        /// Requested new total, including previous executions.
        total: Num,
        /// Venue accepted the adjustment.
        accepted: bool,
    },
    /// Venue execution identifier, side and positive incremental quantity.
    Trade(String, galata_wire::Side, Num),
    /// Explicit cancellation, including confirmed startup cleanup.
    Cancelled,
}

impl<T: PartialEq> Snapshot<T> {
    /// Consume the candidate so an invalid prefix cannot be committed.
    pub fn recover(
        self,
        facts: impl IntoIterator<Item = Observation>,
        inventory: &Inventory<T>,
    ) -> Result<Self, Error> {
        let candidate = self.observe(facts)?;
        candidate
            .ready_for_handover(Some(inventory))
            .then_some(candidate)
            .ok_or(Error::Invalid)
    }

    /// Bind the order direction before sending, so the first fill must match.
    pub fn reserve_directed(&mut self, child: Child, side: galata_wire::Side) -> Result<(), Error> {
        let id = child.report.value.child_id.clone();
        self.reserve(child)?;
        self.fill_sides.insert(id, side);
        Ok(())
    }

    /// A predecessor filled after its full-size replacement was staged.
    pub fn renewal_race(&self) -> bool {
        self.renewal_race
    }

    /// Durably stage an unchanged-size replacement before signing it.
    /// Known partial fills preclude signing the original size again.
    pub fn begin_renewal(&mut self, label: &str, old: &str, at: i64) -> Result<(), Error> {
        let c = self.children.get(label).ok_or(Error::Invalid)?;
        let r = &c.report.value;
        if self.renewal_race
            || r.client_id != label
            || r.venue_id.as_deref() != Some(old)
            || r.state != State::Open
            || !r.filled.is_zero()
            || !c.fills.is_empty()
        {
            return Err(Error::Invalid);
        }
        let revision = c.revision.checked_add(1).ok_or(Error::Invalid)?;
        let op = Operation::Amend(c.total);
        if self.stage(label, at, Event::Request(revision, op.clone()))?
            != Effect::Send(revision, op)
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    /// Switch to a distinct venue identifier without losing predecessor ownership.
    pub fn confirm_renewal(
        &mut self,
        label: &str,
        old: &str,
        new: &str,
        at: i64,
    ) -> Result<(), Error> {
        let c = self.children.get(label).ok_or(Error::Invalid)?;
        if c.report.value.venue_id.as_deref() != Some(old)
            || c.report.value.client_id != label
            || c.pending != Some(Operation::Amend(c.total))
            || new.is_empty()
            || self.client_for_order(new).is_some()
            || self.predecessors.contains_key(old)
            || !c.report.value.filled.is_zero()
        {
            return Err(Error::Invalid);
        }
        if self.stage(label, at, Event::Accepted(c.revision, new.to_owned()))? != Effect::Report {
            return Err(Error::Invalid);
        }
        self.predecessors.insert(old.to_owned(), label.to_owned());
        Ok(())
    }

    /// Match ledger executions which carry only the venue order ID.
    pub fn client_for_order(&self, order: &str) -> Option<&str> {
        self.predecessors
            .get(order)
            .and_then(|id| self.children.get(id))
            .or_else(|| {
                self.children
                    .values()
                    .find(|c| c.report.value.venue_id.as_deref() == Some(order))
            })
            .map(|c| c.report.value.client_id.as_str())
    }

    /// Fold authoritative events into an already verified session. This does
    /// not establish ownership or replace the full inventory check at startup.
    pub fn observe(mut self, facts: impl IntoIterator<Item = Observation>) -> Result<Self, Error> {
        let mut clients = BTreeMap::new();
        let mut orders = self.predecessors.clone();
        let renewed: BTreeSet<_> = self.predecessors.values().cloned().collect();
        if orders
            .iter()
            .any(|(order, id)| order.is_empty() || !self.children.contains_key(id))
        {
            return Err(Error::Invalid);
        }
        for (id, child) in &self.children {
            let scope = child.report();
            let r = &scope.value;
            if scope.venue != self.venue
                || scope.alias != self.alias
                || id != &r.child_id
                || clients.insert(r.client_id.clone(), id.clone()).is_some()
                || r.venue_id
                    .as_ref()
                    .is_some_and(|v| v.is_empty() || orders.insert(v.clone(), id.clone()).is_some())
            {
                return Err(Error::Invalid);
            }
        }
        for Observation {
            venue,
            alias,
            ticker,
            client,
            order,
            at,
            fact,
        } in facts
        {
            let id = clients.get(&client).ok_or(Error::Invalid)?;
            let child = &self.children[id];
            let previous = child.report.value.venue_id.as_ref();
            let retired = self.predecessors.get(&order) == Some(id);
            if venue != self.venue
                || alias != self.alias
                || ticker != child.report.ticker
                || order.is_empty()
                || (!retired && previous.is_some_and(|v| v != &order))
                || orders.get(&order).is_some_and(|v| v != id)
            {
                return Err(Error::Invalid);
            }
            if let Fact::Placed(revision) = fact {
                if retired || revision != child.revision {
                    return Err(Error::Invalid);
                }
                if previous.is_some() && child.pending.is_none() {
                    continue;
                }
                if child.pending != Some(Operation::Place) {
                    return Err(Error::Invalid);
                }
                orders.insert(order.clone(), id.clone());
                if self.stage(id, at, Event::Accepted(revision, order))? != Effect::Report {
                    return Err(Error::Invalid);
                }
                continue;
            }
            if previous.is_none() {
                return Err(Error::Invalid);
            }
            match fact {
                Fact::Amendment {
                    revision,
                    total,
                    accepted,
                } => {
                    if revision != child.revision || retired {
                        return Err(Error::Invalid);
                    }
                    let op = Operation::Amend(total);
                    if child.pending.is_none() && child.receipt == Some((op.clone(), accepted)) {
                        continue;
                    }
                    if child.pending.as_ref() != Some(&op) || total == child.total {
                        return Err(Error::Invalid);
                    }
                    let event = if accepted {
                        Event::Accepted(revision, order)
                    } else {
                        Event::Refused(revision)
                    };
                    if self.stage(id, at, event)? != Effect::Report {
                        return Err(Error::Invalid);
                    }
                }
                Fact::Trade(trade, side, qty) => {
                    if self
                        .fill_sides
                        .insert(id.clone(), side)
                        .is_some_and(|s| s != side)
                    {
                        return Err(Error::Invalid);
                    }
                    // A renewal starts only with zero fills. Hence all fills
                    // on a renewed child can use order-scoped trade keys.
                    if trade.is_empty() {
                        return Err(Error::Invalid);
                    }
                    let trade = if renewed.contains(id) {
                        format!("{}:{}{}", order.len(), order, trade)
                    } else {
                        trade
                    };
                    let ticker = child.report.ticker.to_string();
                    let changing_size =
                        matches!(child.pending,Some(Operation::Amend(q)) if q!=child.total);
                    match self.stage(id, at, Event::Fill(trade, qty))? {
                        Effect::Ignore => continue,
                        Effect::Report => {}
                        // Account for a racing execution, keeping the outbox
                        // unresolved until a definitive size receipt.
                        Effect::Reconcile if changing_size => {}
                        _ => return Err(Error::Invalid),
                    }
                    self.renewal_race |= retired;
                    let current = self.positions.get(&ticker).copied().unwrap_or_default();
                    let delta = match side {
                        galata_wire::Side::Bid => qty,
                        galata_wire::Side::Ask => -qty,
                    };
                    let position = current.checked_add(delta).ok_or(Error::Invalid)?;
                    if position.is_zero() {
                        self.positions.remove(&ticker);
                    } else {
                        self.positions.insert(ticker, position);
                    }
                }
                Fact::Cancelled if retired || child.report.value.state == State::Cancelled => {
                    continue;
                }
                Fact::Cancelled if matches!(child.pending, None | Some(Operation::Cancel)) => {
                    if self.stage(id, at, Event::Cancelled)? != Effect::Report {
                        return Err(Error::Invalid);
                    }
                }
                _ => return Err(Error::Invalid),
            }
        }
        Ok(self)
    }
}

/// Typed controller recovery and owner-scoped observations.
pub mod controllers;
