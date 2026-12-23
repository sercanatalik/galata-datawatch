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
        if positions != &self.positions || !self.outbox.is_empty() {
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
