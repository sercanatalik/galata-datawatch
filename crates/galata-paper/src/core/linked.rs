//! Apply relationship deltas after a matching batch. Both siblings can fill
//! before the first cancellation reaches the simulated book.
use super::*;
use galata_exec_core::composite::{Action, Group, Link};
use galata_wire::execution::{Error, Permission};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Orders {
    alias: Alias,
    group: Group,
    terms: BTreeMap<String, Place>,
    expiry: Option<i64>,
}

impl Orders {
    pub(super) fn contains(&self, a: &Alias, id: &str) -> bool {
        self.alias == *a && self.terms.contains_key(id)
    }
    fn withdraw(&self, engine: &mut Engine, out: &mut Out) {
        for id in self.terms.keys() {
            engine.close(
                &self.alias,
                id,
                "cancelled",
                Some("linked withdrawal".into()),
                out,
            );
        }
    }
}

impl Engine {
    /// Start one authorized managed limit relationship. The templates supply
    /// prices and sides. A partially filled entry controls the active exit size.
    pub fn link(
        &mut self,
        alias: Alias,
        link: Link,
        legs: Vec<Place>,
        expiry: Option<i64>,
        permission: Permission,
    ) -> Result<Step, Error> {
        let account = self.accounts.get(&alias).ok_or(Error::Unauthorized)?;
        let (parent, ids) = match &link {
            // Limit templates cannot encode the stop loss.
            Link::Bracket(..) => return Err(Error::Unsupported),
            Link::Otoco(p, a, b) => (Some(p), vec![p, a, b]),
            Link::Oto(p, a) => (Some(p), vec![p, a]),
            Link::Oco(a, b) => (None, vec![a, b]),
        };
        let first = legs.first().ok_or(Error::Invalid)?;
        if ids.len() != legs.len()
            || expiry.is_some_and(|e| e <= self.now)
            || first.strategy.is_empty()
        {
            return Err(Error::Invalid);
        }
        let size = first.size;
        let mut clients = BTreeSet::new();
        for p in &legs {
            if !ids.contains(&&p.order_id)
                || p.size != size
                || p.venue != first.venue
                || p.ticker != first.ticker
                || p.strategy != first.strategy
                || p.client_order_id.is_empty()
                || !clients.insert(&p.client_order_id)
                || p.order_type != OrderType::Limit
                || p.limit_price.is_none_or(|q| q <= Num::ZERO)
                || p.time_in_force != TimeInForce::Gtc
                || self.reserved(&alias, &p.order_id)
                || account.open.contains_key(&p.order_id)
                || account.closed.contains_key(&p.order_id)
            {
                return Err(Error::Invalid);
            }
        }
        let terms: BTreeMap<_, _> = legs.into_iter().map(|p| (p.order_id.clone(), p)).collect();
        if terms.len() != ids.len() {
            return Err(Error::Invalid);
        }
        if let Some(id) = parent {
            let entry = &terms[id];
            if entry.reduce_only
                || terms
                    .values()
                    .any(|p| p.order_id != *id && (!p.reduce_only || p.side == entry.side))
            {
                return Err(Error::Invalid);
            }
        }
        let group = Group::new(link, size, expiry, permission)?;
        self.linked.push(Orders {
            alias,
            group,
            terms,
            expiry,
        });
        let mut out = Out::default();
        self.sync_links(&mut out);
        self.disarm_flat();
        self.publish(&mut out);
        Ok(Step {
            envelopes: out.envelopes,
            refusals: out.refusals,
        })
    }

    pub(super) fn expire_links(&mut self, out: &mut Out) {
        let mut groups = std::mem::take(&mut self.linked);
        groups.retain(|g| {
            if g.expiry.is_some_and(|end| self.now >= end) {
                g.withdraw(self, out);
                false
            } else {
                true
            }
        });
        self.linked = groups;
    }

    pub(super) fn link_command(&mut self, alias: &Alias, command: &Command, out: &mut Out) -> bool {
        let id = match command {
            Command::CancelAll | Command::Reset { .. } => None,
            Command::Cancel { order_id } => Some(order_id),
            Command::Amend { order_id, .. }
                if self.linked.iter().any(|g| g.contains(alias, order_id)) =>
            {
                out.refusals
                    .push("withdraw the linked group before amending".into());
                return true;
            }
            _ => return false,
        };
        let mut groups = std::mem::take(&mut self.linked);
        let before = groups.len();
        groups.retain(|g| {
            if g.alias == *alias && id.is_none_or(|i| g.contains(alias, i)) {
                g.withdraw(self, out);
                false
            } else {
                true
            }
        });
        self.linked = groups;
        id.is_some() && before != self.linked.len()
    }

    pub(super) fn sync_links(&mut self, out: &mut Out) {
        if self.linked.is_empty() {
            return;
        }
        let mut groups = std::mem::take(&mut self.linked);
        groups.retain_mut(|g| {
            let mut cursor = 0;
            // One entry and up to two immediate children. Each pass consumes
            // only new fills from this fold, never historical tape rows.
            for _ in 0..=g.terms.len() {
                let mut failed = false;
                for e in &out.envelopes[cursor..] {
                    if let (Address::Account { account, .. }, Event::Fill(f)) =
                        (&e.address, &e.event)
                        && g.contains(account, &f.order_id)
                    {
                        failed |= g.group.execution(&f.order_id, f.size, self.now).is_err();
                    }
                }
                cursor = out.envelopes.len();
                let actions = g.group.tick(self.now);
                if failed || actions.contains(&Action::Reconcile) {
                    break;
                }
                for id in g
                    .terms
                    .keys()
                    .filter(|id| !g.group.desired().contains_key(*id))
                {
                    self.close(
                        &g.alias,
                        id,
                        "cancelled",
                        Some("linked sibling".into()),
                        out,
                    );
                }
                if g.group.desired().is_empty() {
                    return false;
                }
                for (id, remaining) in g.group.desired() {
                    let a = &self.accounts[&g.alias];
                    let errors = out.refusals.len();
                    if let Some(o) = a.open.get(id) {
                        if o.remaining() != *remaining {
                            self.amend(0, &g.alias, id, None, Some(o.filled + *remaining), out);
                        }
                    } else if a.closed.contains_key(id) {
                        failed = true;
                        break;
                    } else {
                        let mut p = g.terms[id].clone();
                        p.size = *remaining;
                        self.place(0, &g.alias, p, out);
                    }
                    if out.refusals.len() != errors {
                        failed = true;
                        break;
                    }
                }
                if failed {
                    break;
                }
                if cursor == out.envelopes.len() {
                    return true;
                }
            }
            g.withdraw(self, out);
            out.refusals.push(format!(
                "{} linked orders {:?} require reconciliation",
                g.alias,
                g.terms.keys()
            ));
            false
        });
        self.linked = groups;
    }
}
