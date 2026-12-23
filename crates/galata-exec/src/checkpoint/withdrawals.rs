//! Durable cancellation of explicitly enrolled, single-owner limit orders.
use crate::{exec::Outcome, live_checkpoint::Session};
use galata_exec_core::recovery::Snapshot;
use galata_wire::{
    exec::{Command, Message, SCHEMA},
    execution::{Owner, State},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const ATTEMPTS: u8 = 3;
const RETRY_MS: u64 = 5_000;

/// Opt in with Some(Withdrawals::default()) on an independently verified
/// account. Legacy checkpoints serialize the absent policy as null.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Withdrawals {
    pending: BTreeMap<String, Pending>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    algo: String,
    attempts: u8,
    due: u64,
    accepted: bool,
}

/// The same account revision owns the orders and their cancellation timers.
pub type AccountState = Snapshot<Option<Withdrawals>>;

impl Withdrawals {
    /// Number of attempts reserved, including an uncertain send.
    pub fn attempts(&self, id: &str) -> Option<u8> {
        self.pending.get(id).map(|p| p.attempts)
    }
    fn next(&self) -> Option<(u64, &str)> {
        self.pending
            .iter()
            .filter(|(_, p)| !p.accepted)
            .map(|(id, p)| (p.due, id.as_str()))
            .min()
    }
    /// Remove only obligations with explicit terminal evidence.
    pub fn reconcile(state: &mut AccountState) {
        if let Some(mut policy) = state.managed.take() {
            policy.pending.retain(|id, _| {
                !state.child(id).is_some_and(|c| {
                    matches!(c.report().value.state, State::Cancelled | State::Filled)
                })
            });
            state.managed = Some(policy);
        }
    }
}

pub(crate) enum Admission {
    Direct,
    Registered,
    Outstanding,
}

impl Session {
    /// Every outstanding withdrawal, as its strategy and client ID. One the
    /// venue accepted is included: only the ledger closes it, and a blocked
    /// account no longer reads the ledger.
    pub(crate) fn withdrawals(&self) -> Vec<(String, String)> {
        self.state
            .managed
            .iter()
            .flat_map(|policy| policy.pending.keys())
            .filter_map(|id| match &self.state.child(id)?.report().owner {
                Owner::Strategy(strategy) => Some((strategy.clone(), id.clone())),
                _ => None,
            })
            .collect()
    }

    pub(crate) fn due(&self) -> Option<(u64, String)> {
        self.state
            .managed
            .as_ref()?
            .next()
            .map(|(at, id)| (at, id.to_owned()))
    }

    // Capture only a withdrawal matching an admitted and mapped live child.
    // Failure to persist never suppresses the original cancellation.
    pub(crate) async fn track_cancel(
        &mut self,
        m: &Message,
        now: u64,
    ) -> Result<Admission, &'static str> {
        let Command::Cancel {
            cloid,
            ticker,
            dex: None,
        } = &m.command
        else {
            return Ok(Admission::Direct);
        };
        let Some(policy) = &self.state.managed else {
            return Ok(Admission::Direct);
        };
        let Some(child) = self.state.child(cloid) else {
            return Ok(Admission::Direct);
        };
        let r = child.report();
        if m.client.is_some()
            || m.algo.is_empty()
            || m.schema_read().is_err()
            || r.venue != m.venue
            || r.alias != m.alias
            || r.ticker != *ticker
            || r.owner != Owner::Strategy(m.strategy.clone())
            || r.value.client_id != *cloid
            || !matches!(r.value.state, State::Open | State::Partial)
            || r.value.venue_id.is_none()
        {
            return Ok(Admission::Direct);
        }
        if let Some(existing) = policy.pending.get(cloid)
            && existing.algo == m.algo
            && !existing.accepted
        {
            return Ok(Admission::Outstanding);
        }
        let mut next = self.state.clone();
        next.managed.as_mut().unwrap().pending.insert(
            cloid.clone(),
            Pending {
                algo: m.algo.clone(),
                attempts: 1,
                due: now.saturating_add(RETRY_MS),
                accepted: false,
            },
        );
        self.save(next).await?;
        Ok(Admission::Registered)
    }

    pub(crate) async fn reserve_retry(
        &mut self,
        id: &str,
        now: u64,
    ) -> Result<Message, &'static str> {
        let mut next = self.state.clone();
        let r = next.child(id).ok_or("missing withdrawal child")?.report();
        let Owner::Strategy(strategy) = &r.owner else {
            return Err("foreign withdrawal");
        };
        if !matches!(r.value.state, State::Open | State::Partial)
            || r.value.client_id != id
            || r.venue != next.venue
            || r.alias != next.alias
            || r.value.venue_id.is_none()
        {
            return Err("unverified withdrawal");
        }
        let mut m = Message {
            schema: SCHEMA,
            venue: r.venue.clone(),
            alias: r.alias.clone(),
            algo: String::new(),
            client: None,
            strategy: strategy.clone(),
            received_micros: i64::try_from(now.saturating_mul(1000)).unwrap_or(i64::MAX),
            command: Command::Cancel {
                cloid: id.to_owned(),
                ticker: r.ticker.clone(),
                dex: None,
            },
        };
        let p = next
            .managed
            .as_mut()
            .and_then(|w| w.pending.get_mut(id))
            .ok_or("missing withdrawal")?;
        p.reserve(now)?;
        m.algo.clone_from(&p.algo);
        self.save(next).await?;
        Ok(m)
    }

    pub(crate) async fn cancel_result(
        &mut self,
        id: &str,
        outcome: &Outcome,
    ) -> Result<(), &'static str> {
        if matches!(outcome, Outcome::Failed(_)) {
            return Ok(());
        }
        let mut next = self.state.clone();
        let pending = &mut next.managed.as_mut().ok_or("missing policy")?.pending;
        if matches!(outcome, Outcome::Sent(_)) {
            // Only the ledger can close the child.
            pending.get_mut(id).ok_or("missing cancellation")?.accepted = true;
        } else {
            pending.remove(id);
        }
        self.save(next).await
    }
}

impl Pending {
    fn reserve(&mut self, now: u64) -> Result<(), &'static str> {
        if self.accepted || self.due > now || self.attempts >= ATTEMPTS || self.algo.is_empty() {
            return Err("unresolved withdrawal requires reconciliation");
        }
        self.attempts += 1;
        self.due = now.saturating_add(RETRY_MS);
        Ok(())
    }
}

#[test]
fn replay_preserves_deadlines_and_attempt_budget() {
    let mut p = Pending {
        algo: "a1".into(),
        attempts: 1,
        due: 5_000,
        accepted: false,
    };
    for at in [5_000, 10_000] {
        assert!(p.reserve(at - 1).is_err());
        p.reserve(at).unwrap();
        p = serde_json::from_slice(&serde_json::to_vec(&p).unwrap()).unwrap();
        assert!(p.reserve(at).is_err());
    }
    assert!(p.reserve(15_000).is_err());
    assert_eq!(p.attempts, 3);
}

impl super::Checkpoint<'_> {
    /// Enable or retire automatic withdrawals on an existing drained account.
    /// Fence both controllers and the signer before the revision and venue
    /// reads. Reconcile explicit terminal facts in the same conditional write.
    pub async fn transfer_withdrawals(
        &self,
        expected: u64,
        enable: bool,
        inventory: &galata_exec_core::recovery::Inventory<()>,
        facts: impl IntoIterator<Item = galata_exec_core::recovery::Observation>,
    ) -> Result<u64, String> {
        let (rev, snapshot) = self
            .read::<Option<Withdrawals>>()
            .await?
            .ok_or("missing execution checkpoint")?;
        if rev != expected || snapshot.managed.is_some() == enable {
            return Err("stale checkpoint or unexpected withdrawal owner".into());
        }
        if !inventory.open.is_empty() {
            return Err("working orders prevent ownership change".into());
        }
        let mut state = snapshot
            .observe(facts)
            .map_err(|_| "conflicting venue evidence")?;
        Withdrawals::reconcile(&mut state);
        let read = galata_exec_core::recovery::Inventory {
            venue: inventory.venue.clone(),
            alias: inventory.alias.clone(),
            positions: inventory.positions.clone(),
            open: inventory.open.clone(),
            managed: state.managed.as_ref().map(|_| Withdrawals::default()),
        };
        if !state.ready_for_handover(Some(&read)) {
            return Err("unresolved account or withdrawal".into());
        }
        state.managed = enable.then(Withdrawals::default);
        self.commit(rev, &state).await
    }
}
