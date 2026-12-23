//! Pure execution transitions. Callers supply time, persist decisions and deliver effects.
pub mod recovery;
use galata_wire::{
    Num,
    execution::{Error, Mode, Report, Scoped, State},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The operation awaiting a definitive reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operation {
    /// First submission.
    Place,
    /// Replace total size including prior fills.
    Amend(Num),
    /// Withdraw the unfilled remainder.
    Cancel,
}

/// A venue response or local request for this child.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    /// Local request with a strictly increasing revision.
    Request(u64, Operation),
    /// Accepted revision and venue order identifier.
    Accepted(u64, String),
    /// Unambiguous rejection of a revision.
    Refused(u64),
    /// Ambiguous result, including timeouts.
    Lost(u64),
    /// Execution identifier and incremental quantity.
    Fill(String, Num),
    /// Venue ended the order independently.
    Cancelled,
}

/// An effect must only be delivered after persistence.
#[derive(Debug, PartialEq, Eq)]
pub enum Effect {
    /// No new information.
    Ignore,
    /// Submit once.
    Send(u64, Operation),
    /// Publish a new observation.
    Report,
    /// Fetch authoritative state before further dispatch.
    Reconcile,
}

/// A serializable child, scoped to one account and owner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Child {
    report: Scoped<Report>,
    total: Num,
    fills: BTreeMap<String, Num>,
    revision: u64,
    pending: Option<Operation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    receipt: Option<(Operation, bool)>,
    updated: i64,
}
impl Child {
    /// Reserve identity before the first request.
    pub fn new(
        scope: Scoped<Num>,
        child_id: String,
        client_id: String,
        mode: Mode,
    ) -> Result<Self, Error> {
        let Scoped {
            venue,
            alias,
            ticker,
            owner,
            intent_id,
            logical_id,
            permission,
            value: total,
        } = scope;
        mode.clone().require(permission.clone())?;
        if total <= Num::ZERO
            || [&child_id, &client_id, &intent_id, &logical_id]
                .iter()
                .any(|s| s.is_empty())
        {
            return Err(Error::Invalid);
        }
        let value = Report {
            child_id,
            client_id,
            venue_id: None,
            mode,
            state: State::Pending,
            filled: Num::ZERO,
            error: None,
        };
        Ok(Self {
            report: Scoped {
                venue,
                alias,
                ticker,
                owner,
                intent_id,
                logical_id,
                permission,
                value,
            },
            total,
            fills: BTreeMap::new(),
            revision: 0,
            pending: None,
            receipt: None,
            updated: 0,
        })
    }
    /// Current projection for reconnecting owners.
    pub fn report(&self) -> &Scoped<Report> {
        &self.report
    }
    /// Apply in journal order. Timestamps never determine fill uniqueness.
    pub fn apply(&mut self, at: i64, event: Event) -> Result<Effect, Error> {
        let r = &mut self.report.value;
        let terminal = matches!(
            r.state,
            State::Filled | State::Cancelled | State::Refused | State::Expired
        );
        let effect = match event {
            Event::Request(v, op) => {
                if v <= self.revision || terminal {
                    return Ok(Effect::Ignore);
                }
                if self.pending.is_some()
                    || r.state == State::Unknown
                    || (self.revision == 0) != matches!(op, Operation::Place)
                    || matches!(op,Operation::Amend(q) if q<=r.filled)
                {
                    return Err(Error::Invalid);
                }
                self.revision = v;
                self.receipt = None;
                self.pending = Some(op.clone());
                Effect::Send(v, op)
            }
            Event::Fill(id, q) => {
                if let Some(old) = self.fills.get(&id) {
                    return if *old == q {
                        Ok(Effect::Ignore)
                    } else {
                        Err(Error::Invalid)
                    };
                }
                if id.is_empty() || q <= Num::ZERO {
                    return Err(Error::Invalid);
                }
                let filled = r.filled.checked_add(q).ok_or(Error::Invalid)?;
                self.fills.insert(id, q);
                r.filled = filled;
                if filled > self.total || r.state == State::Refused {
                    r.state = State::Unknown;
                    r.error = Some(Error::Unknown);
                    Effect::Reconcile
                } else if r.state == State::Unknown
                    || matches!(self.pending, Some(Operation::Amend(_)))
                {
                    Effect::Reconcile
                } else {
                    if filled == self.total {
                        r.state = State::Filled
                    } else if !terminal {
                        r.state = State::Partial
                    }
                    Effect::Report
                }
            }
            Event::Cancelled => {
                if terminal {
                    return Ok(Effect::Ignore);
                }
                self.pending = None;
                r.state = State::Cancelled;
                r.error = None;
                Effect::Report
            }
            Event::Lost(v) => {
                if self.revision == v && terminal {
                    self.pending = None;
                }
                if self.revision != v || self.pending.is_none() || terminal {
                    return Ok(Effect::Ignore);
                }
                r.state = State::Unknown;
                r.error = Some(Error::Unknown);
                Effect::Reconcile
            }
            Event::Accepted(v, _) | Event::Refused(v) => {
                if self.revision != v {
                    return Ok(Effect::Ignore);
                }
                let positive = matches!(&event, Event::Accepted(..));
                if self.pending.is_none() {
                    if self.receipt.as_ref().is_some_and(|(_, ok)| *ok != positive)
                        || matches!(&event,Event::Accepted(_,id) if r.venue_id.as_ref().is_some_and(|old|old!=id))
                    {
                        return Err(Error::Invalid);
                    }
                    return Ok(Effect::Ignore);
                }
                let accepted = if let Event::Accepted(_, id) = event {
                    if id.is_empty()
                        || (self.pending == Some(Operation::Cancel)
                            && r.venue_id.as_ref() != Some(&id))
                    {
                        return Err(Error::Invalid);
                    }
                    r.venue_id = Some(id);
                    true
                } else {
                    false
                };
                let op = self.pending.take().unwrap();
                self.receipt = Some((op.clone(), accepted));
                if let (true, Operation::Amend(q)) = (accepted, &op) {
                    self.total = *q
                }
                r.error = None;
                r.state = if r.filled > self.total
                    || (!accepted && op == Operation::Place && r.filled > Num::ZERO)
                {
                    r.error = Some(Error::Unknown);
                    State::Unknown
                } else if r.filled == self.total {
                    State::Filled
                } else if accepted && op == Operation::Cancel {
                    State::Cancelled
                } else if !accepted && op == Operation::Place {
                    State::Refused
                } else if r.filled > Num::ZERO {
                    State::Partial
                } else {
                    State::Open
                };
                if r.state == State::Unknown {
                    Effect::Reconcile
                } else {
                    Effect::Report
                }
            }
        };
        self.updated = self.updated.max(at);
        Ok(effect)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Event::*;
    use galata_wire::execution::{Owner, Permission};
    fn child() -> Child {
        let mut c = Child::new(
            Scoped {
                venue: "hyperliquid".parse().unwrap(),
                alias: "alice".parse().unwrap(),
                ticker: "BTC".parse().unwrap(),
                owner: Owner::Strategy("maker".into()),
                permission: Permission::NativeOnly,
                intent_id: "i".into(),
                logical_id: "l".into(),
                value: 10.into(),
            },
            "child".into(),
            "client".into(),
            Mode::Native,
        )
        .unwrap();
        c.apply(1, Request(1, Operation::Place)).unwrap();
        c
    }
    #[test]
    fn replay_and_late_fills() {
        let mut c = child();
        for (t, e) in [
            Fill("a".into(), 3.into()),
            Accepted(1, "42".into()),
            Request(2, Operation::Amend(9.into())),
            Refused(2),
            Request(3, Operation::Cancel),
            Accepted(3, "42".into()),
            Accepted(2, "41".into()),
            Fill("a".into(), 3.into()),
            Fill("b".into(), 2.into()),
        ]
        .into_iter()
        .enumerate()
        {
            c.apply(t as i64, e).unwrap();
        }
        assert_eq!(c.report.value.state, State::Cancelled);
        assert_eq!(c.report.value.filled, 5.into());
        assert_eq!(c.report.value.venue_id.as_deref(), Some("42"));
        assert_eq!(
            serde_json::from_slice::<Child>(&serde_json::to_vec(&c).unwrap()).unwrap(),
            c
        );
    }
    #[test]
    fn ambiguity_blocks_dispatch() {
        let mut c = child();
        assert_eq!(c.apply(3, Lost(1)), Ok(Effect::Reconcile));
        assert_eq!(c.report.value.state, State::Unknown);
        assert_eq!(
            c.apply(4, Request(2, Operation::Place)),
            Err(Error::Invalid)
        );
        c.apply(5, Accepted(1, "42".into())).unwrap();
        c.apply(6, Request(2, Operation::Cancel)).unwrap();
        c.apply(8, Fill("f".into(), 10.into())).unwrap();
        c.apply(7, Refused(2)).unwrap();
        assert_eq!(c.report.value.state, State::Filled);
    }
}

/// A venue owns translation, signing and transport. Paper owns its simulator.
/// Associated types keep credentials and transport types out of the core.
pub trait Adapter {
    /// One input in the adapter's protocol.
    type Input;
    /// Response including any venue-specific evidence.
    type Output;
    /// Dispatch without automatic retries.
    fn dispatch(&mut self, input: Self::Input) -> impl Future<Output = Self::Output>;
}
pub mod composite;
pub mod conditional;
pub mod orders;
pub mod schedule;
pub mod sizing;
pub mod slot;
pub mod target;
pub mod tracked;
