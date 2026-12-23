//! Managed relationships. Effects describe desired remaining quantities.
use galata_wire::{
    Num,
    execution::{Error, Mode, Permission},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Logical identifiers, scoped by the enclosing account and owner.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Link {
    /// Entry, take profit and stop loss.
    Bracket(String, String, String),
    /// Two immediately active alternatives.
    Oco(String, String),
    /// Entry and one dependent child.
    Oto(String, String),
    /// Entry and two alternatives.
    Otoco(String, String, String),
}
/// Persist these effects together with the relationship.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Activate or resize to this remaining quantity.
    Set(String, Num),
    /// Withdraw a working member.
    Cancel(String),
    /// Conflicting fills or a late entry require account reconciliation.
    Reconcile,
}
/// One managed relationship. Venue-attached TP/SL uses legacy native grouping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    parent: Option<String>,
    exits: Vec<String>,
    size: Num,
    expiry: Option<i64>,
    fills: BTreeMap<String, Num>,
    desired: BTreeMap<String, Num>,
    winner: Option<String>,
    cancelled: bool,
    conflict: bool,
}
impl Group {
    /// Create with validated, distinct identities. Call tick to activate.
    pub fn new(
        link: Link,
        size: Num,
        expiry: Option<i64>,
        permission: Permission,
    ) -> Result<Self, Error> {
        Mode::Managed.require(permission)?;
        let (parent, exits) = match link {
            Link::Bracket(p, a, b) | Link::Otoco(p, a, b) => (Some(p), vec![a, b]),
            Link::Oto(p, a) => (Some(p), vec![a]),
            Link::Oco(a, b) => (None, vec![a, b]),
        };
        let mut fills = BTreeMap::new();
        for id in parent.iter().chain(&exits) {
            if id.is_empty() || fills.insert(id.clone(), Num::ZERO).is_some() {
                return Err(Error::Invalid);
            }
        }
        if size <= Num::ZERO {
            return Err(Error::Invalid);
        }
        Ok(Self {
            parent,
            exits,
            size,
            expiry,
            fills,
            desired: BTreeMap::new(),
            winner: None,
            cancelled: false,
            conflict: false,
        })
    }
    /// The executor coordinates these legs. No atomic venue guarantee.
    pub fn mode(&self) -> Mode {
        Mode::Managed
    }
    /// Remaining quantities after a whole matching batch, including concurrent fills.
    pub fn desired(&self) -> &BTreeMap<String, Num> {
        &self.desired
    }

    /// Accumulate one internally generated fill in the current engine step.
    pub fn execution(&mut self, id: &str, size: Num, now: i64) -> Result<(), Error> {
        let total = self
            .fills
            .get(id)
            .and_then(|q| q.checked_add(size))
            .ok_or(Error::Invalid)?;
        if size <= Num::ZERO {
            return Err(Error::Invalid);
        }
        self.fill(id, total, now)?;
        Ok(())
    }

    /// Update with cumulative execution. The first positive exit elects a winner.
    pub fn fill(&mut self, id: &str, total: Num, now: i64) -> Result<Vec<Action>, Error> {
        let Some(old) = self.fills.get_mut(id) else {
            return Err(Error::Invalid);
        };
        if total < Num::ZERO {
            return Err(Error::Invalid);
        }
        if total > *old {
            *old = total;
            if self.exits.iter().any(|e| e == id) {
                self.conflict |= self.winner.get_or_insert_with(|| id.into()) != id;
            } else if self.cancelled {
                self.conflict = true
            }
        }
        Ok(self.tick(now))
    }
    /// Explicit withdrawal includes any remaining parent.
    pub fn cancel(&mut self, now: i64) -> Vec<Action> {
        self.cancelled = true;
        self.tick(now)
    }
    /// Derive deltas from current fills, including partial parent activation.
    pub fn tick(&mut self, now: i64) -> Vec<Action> {
        self.cancelled |= self.expiry.is_some_and(|t| now >= t);
        let activated = self.parent.as_ref().map_or(self.size, |id| self.fills[id]);
        let exited = self
            .exits
            .iter()
            .try_fold(Num::ZERO, |s, id| s.checked_add(self.fills[id]));
        self.conflict |= activated > self.size || exited.is_none_or(|q| q > activated);
        let mut next = BTreeMap::new();
        if !self.cancelled && !self.conflict {
            if let Some(p) = &self.parent
                && activated < self.size
                && self.winner.is_none()
            {
                next.insert(p.clone(), self.size - activated);
            }
            let remaining = activated - exited.unwrap();
            for e in &self.exits {
                if remaining > Num::ZERO && self.winner.as_ref().is_none_or(|w| w == e) {
                    next.insert(e.clone(), remaining);
                }
            }
        }
        let mut out = Vec::new();
        for id in self.desired.keys() {
            if !next.contains_key(id) {
                out.push(Action::Cancel(id.clone()))
            }
        }
        for (id, q) in &next {
            if self.desired.get(id) != Some(q) {
                out.push(Action::Set(id.clone(), *q))
            }
        }
        self.desired = next;
        if self.conflict {
            out.push(Action::Reconcile)
        }
        out
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use Action::*;
    fn group(link: Link) -> Group {
        Group::new(link, 10.into(), Some(50), Permission::AllowManaged).unwrap()
    }
    #[test]
    fn partial_parent_and_racing_children() {
        for link in [
            Link::Bracket("p".into(), "a".into(), "b".into()),
            Link::Otoco("p".into(), "a".into(), "b".into()),
        ] {
            let mut g = group(link);
            assert_eq!(g.tick(1), [Set("p".into(), 10.into())]);
            let effects = g.fill("p", 4.into(), 2).unwrap();
            assert!(
                effects.contains(&Set("a".into(), 4.into()))
                    && effects.contains(&Set("b".into(), 4.into()))
            );
            let mut g: Group = serde_json::from_slice(&serde_json::to_vec(&g).unwrap()).unwrap();
            assert!(g.tick(3).is_empty());
            assert!(
                g.fill("a", 1.into(), 4)
                    .unwrap()
                    .contains(&Cancel("b".into()))
            );
            assert!(g.fill("a", 1.into(), 5).unwrap().is_empty());
            assert!(g.fill("b", 1.into(), 6).unwrap().contains(&Reconcile));
        }
    }
    #[test]
    fn cancellation_and_expiry() {
        let mut g = group(Link::Oco("a".into(), "b".into()));
        assert_eq!(g.tick(0).len(), 2);
        assert_eq!(g.cancel(1).len(), 2);
        assert!(g.cancel(2).is_empty());
        let mut g = group(Link::Oto("p".into(), "a".into()));
        g.tick(1);
        assert!(
            g.fill("p", 2.into(), 2)
                .unwrap()
                .contains(&Set("a".into(), 2.into()))
        );
        assert_eq!(g.tick(50).len(), 2);
        assert!(g.tick(51).is_empty());
    }
}
