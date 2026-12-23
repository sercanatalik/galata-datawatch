//! Managed paper exits. The engine owns both the evaluator and child acceptance.
use super::*;
use galata_exec_core::conditional::{Decision, Protection, Reference, Watch};
use galata_wire::execution::{Error, Instruction, Permission, Product as Contract, Route};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Exit {
    pub(super) alias: Alias,
    child: Place,
    armed: i64,
    watch: Watch,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Book {
    pub(super) exits: Vec<Exit>,
    halted: BTreeSet<Alias>,
}

impl Book {
    pub(super) fn empty(&self) -> bool {
        self.exits.is_empty() && self.halted.is_empty()
    }
}

impl Engine {
    /// Register an already authorized paper intent. Ordinary commands cannot opt in implicitly.
    pub fn protect(
        &mut self,
        alias: Alias,
        child: Place,
        rule: Protection,
        permission: Permission,
    ) -> Result<(), Error> {
        let account = self.accounts.get(&alias).ok_or(Error::Unauthorized)?;
        let net = self.net(account, &child.venue, &child.ticker);
        let key = (child.venue.clone(), child.ticker.clone());
        let product = match self
            .markets
            .get(&key)
            .and_then(|m| m.product(&key.0, &key.1).ok())
        {
            Some(Product::Perp { .. }) => Contract::Perpetual,
            Some(Product::Option { expiry_micros, .. }) if expiry_micros > self.now => {
                Contract::Option
            }
            Some(Product::Spot { .. }) => Contract::Spot,
            _ => return Err(Error::Unsupported),
        };
        let valid = match rule.exit {
            Instruction::Market => {
                child.order_type == OrderType::Market && child.limit_price.is_none()
            }
            Instruction::Limit(p) => {
                child.order_type == OrderType::Limit && child.limit_price == Some(p)
            }
            _ => false,
        };
        if !valid
            || !child.reduce_only
            || child.side != rule.side
            || child.size <= Num::ZERO
            || child.size > net.abs()
            || (net > Num::ZERO) == (child.side == Side::Bid)
            || child.order_id.is_empty()
            || child.client_order_id.is_empty()
            || child.strategy.is_empty()
            || rule.expires.is_some_and(|end| end <= self.now)
            || account.open.contains_key(&child.order_id)
            || account.closed.contains_key(&child.order_id)
            || self.reserved(&alias, &child.order_id)
        {
            return Err(Error::Invalid);
        }
        let watch = Watch::new(rule, Route::Paper, product, permission)?;
        self.protection.exits.push(Exit {
            alias,
            child,
            armed: self.now,
            watch,
        });
        Ok(())
    }

    /// Pause only managed exit dispatch. Crossings latch until a fresh tick after resume.
    pub fn pause_exits(&mut self, alias: &Alias, paused: bool) -> Result<(), Error> {
        if !self.accounts.contains_key(alias) {
            return Err(Error::Unauthorized);
        }
        if paused {
            self.protection.halted.insert(alias.clone());
        } else if self.protection.halted.remove(alias) {
            for x in &mut self.protection.exits {
                if x.alias == *alias {
                    x.armed = self.now;
                }
            }
        }
        Ok(())
    }

    pub(super) fn reserved(&self, alias: &Alias, id: &str) -> bool {
        self.linked.iter().any(|g| g.contains(alias, id))
            || self
                .protection
                .exits
                .iter()
                .any(|x| &x.alias == alias && x.child.order_id == id)
    }
    pub(super) fn withdraw_watch(&mut self, alias: &Alias, id: &str) -> bool {
        let count = self.protection.exits.len();
        self.protection
            .exits
            .retain(|x| &x.alias != alias || x.child.order_id != id);
        self.protection.exits.len() != count
    }
    pub(super) fn disarm_flat(&mut self) {
        let mut exits = std::mem::take(&mut self.protection.exits);
        exits.retain(|x| {
            let p = &x.child;
            !x.watch.expired(self.now)
                && self.accounts.get(&x.alias).is_some_and(|a| {
                    let net = self.net(a, &p.venue, &p.ticker);
                    !net.is_zero() && (net > Num::ZERO) == (p.side == Side::Ask)
                })
        });
        self.protection.exits = exits;
    }
    pub(super) fn fire_exits(&mut self, key: &Key, env: &Envelope, out: &mut Out) {
        let Some(at) = env.at_micros else { return };
        let stale = self.config.stale(&key.0);
        let mut ready = Vec::new();
        self.protection.exits.retain_mut(|x| {
            let p = &x.child;
            if p.venue != key.0 || p.ticker != key.1 || at <= x.armed || at > env.recv_micros {
                return true;
            }
            let (source, price) = match &env.event {
                Event::Mark(m) => (Reference::Mark, m.mark),
                Event::Quote(q) => (
                    Reference::Touch,
                    if p.side == Side::Ask {
                        q.bid_px
                    } else {
                        q.ask_px
                    },
                ),
                _ => return true,
            };
            let Some(price) = price else { return true };
            match x.watch.observe(
                self.now,
                at,
                stale,
                source,
                price,
                self.protection.halted.contains(&x.alias),
            ) {
                Decision::Fire(_) => {
                    ready.push((x.alias.clone(), p.clone()));
                    false
                }
                Decision::Expired => false,
                _ => true,
            }
        });
        for (alias, child) in ready {
            self.place(env.seq, &alias, child, out);
        }
    }
}
