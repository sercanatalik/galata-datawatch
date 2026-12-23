//! Protection evaluated against a declared reference. Never translate a managed stop into a plain order before firing.
use galata_wire::{
    Num, Side,
    exec::TriggerKind,
    execution::{Error, Instruction, Mode, Permission, Product, Route},
};
use serde::{Deserialize, Serialize};

/// Which price moves the trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reference {
    /// Venue mark.
    Mark,
    /// Best executable bid for a sell, ask for a buy.
    Touch,
}

/// Closing instruction. A trailing distance is a fraction of the best reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Protection {
    /// Closing side.
    pub side: Side,
    /// Stop or take profit.
    pub kind: TriggerKind,
    /// Conditional market or limit.
    pub exit: Instruction,
    /// Fixed threshold or optional trailing activation price.
    pub threshold: Option<Num>,
    /// A positive fraction below one selects trailing behavior.
    pub trail: Option<Num>,
    /// Only this source may advance the order.
    pub reference: Reference,
    /// Exclusive deadline in microseconds.
    pub expires: Option<i64>,
}
impl Protection {
    /// Route capability, subject to the caller's independent account and grant checks.
    pub fn resolve(
        &self,
        route: Route,
        product: Product,
        permission: Permission,
    ) -> Result<Mode, Error> {
        if self.threshold.is_some_and(|p| p <= Num::ZERO)
            || self.trail.is_some_and(|d| d <= Num::ZERO || d >= Num::ONE)
            || self.trail.is_none() && self.threshold.is_none()
            || self.kind == TriggerKind::TakeProfit && self.threshold.is_none()
            || matches!(self.exit,Instruction::Limit(p) if p<=Num::ZERO)
        {
            return Err(Error::Invalid);
        }
        let mode = match (&route, &self.exit) {
            (Route::HyperliquidClient, Instruction::Market)
                if product == Product::Perpetual
                    && self.trail.is_none()
                    && self.reference == Reference::Mark
                    && self.expires.is_none() =>
            {
                Mode::Native
            }
            (Route::Paper, Instruction::Market | Instruction::Limit(_)) => Mode::Managed,
            (Route::HyperliquidClient, Instruction::Limit(_)) if product == Product::Perpetual => {
                Mode::Managed
            }
            _ => Mode::Unsupported,
        };
        mode.require(permission)
    }
}

/// Result of one observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// No transition.
    Wait,
    /// Price cannot be trusted.
    Stale,
    /// Trigger latched while new dispatch is forbidden.
    Blocked,
    /// Lifetime ended before dispatch.
    Expired,
    /// Commit with a reduce-only child before submitting.
    Fire(Instruction),
}
/// Durable evaluator. Restore together with the child outbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watch {
    rule: Protection,
    best: Option<Num>,
    last: Option<i64>,
    latched: bool,
    done: bool,
}
impl Watch {
    /// Explicit managed permission is required even for paper.
    pub fn new(
        rule: Protection,
        route: Route,
        product: Product,
        permission: Permission,
    ) -> Result<Self, Error> {
        if rule.resolve(route, product, permission)? != Mode::Managed {
            return Err(Error::Unsupported);
        }
        Ok(Self {
            rule,
            best: None,
            last: None,
            latched: false,
            done: false,
        })
    }
    /// An expired declaration no longer reserves a future child.
    pub fn expired(&self, now: i64) -> bool {
        self.rule.expires.is_some_and(|end| now >= end)
    }
    /// Observe one sequenced reference, with all times in microseconds.
    pub fn observe(
        &mut self,
        now: i64,
        at: i64,
        max_age: i64,
        source: Reference,
        price: Num,
        halted: bool,
    ) -> Decision {
        if self.done {
            return Decision::Wait;
        }
        let r = &self.rule;
        if r.expires.is_some_and(|end| now >= end) {
            self.done = true;
            return Decision::Expired;
        }
        if source != r.reference
            || price <= Num::ZERO
            || at > now
            || now.saturating_sub(at) > max_age
            || self.last.is_some_and(|t| at <= t)
        {
            return Decision::Stale;
        }
        self.last = Some(at);
        let sell = r.side == Side::Ask;
        let reached = |p| if sell { price >= p } else { price <= p };
        if let Some(d) = r.trail {
            if self.best.is_some() || r.threshold.is_none_or(reached) {
                let best = match self.best {
                    Some(b) if !reached(b) => b,
                    _ => price,
                };
                self.best = Some(best);
                let factor = if sell { Num::ONE - d } else { Num::ONE + d };
                let Some(level) = best.checked_mul(factor) else {
                    return Decision::Stale;
                };
                self.latched |= if sell { price <= level } else { price >= level };
            }
        } else if let Some(p) = r.threshold {
            self.latched |= price == p || reached(p) == (r.kind == TriggerKind::TakeProfit);
        }
        if !self.latched {
            return Decision::Wait;
        }
        if halted {
            return Decision::Blocked;
        }
        self.done = true;
        Decision::Fire(r.exit.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Decision::*;
    fn rule(side: Side) -> Protection {
        Protection {
            side,
            kind: TriggerKind::TakeProfit,
            exit: Instruction::Market,
            threshold: Some(100.into()),
            trail: Some(Num::new(1, 1)),
            reference: Reference::Touch,
            expires: Some(20),
        }
    }
    fn watch(r: Protection) -> Watch {
        Watch::new(
            r,
            Route::Paper,
            Product::Perpetual,
            Permission::AllowManaged,
        )
        .unwrap()
    }
    #[test]
    fn activation_halt_recovery_and_expiry() {
        for (side, start, peak, back) in [(Side::Ask, 90, 120, 108), (Side::Bid, 110, 80, 88)] {
            let mut w = watch(rule(side));
            let tick =
                |w: &mut Watch, t, p: i32, h| w.observe(t, t, 1, Reference::Touch, p.into(), h);
            assert_eq!(tick(&mut w, 1, start, false), Wait);
            assert_eq!(
                w.observe(6, 2, 1, Reference::Touch, peak.into(), false),
                Stale
            );
            assert_eq!(tick(&mut w, 7, peak, false), Wait);
            let mut w: Watch = serde_json::from_slice(&serde_json::to_vec(&w).unwrap()).unwrap();
            assert_eq!(tick(&mut w, 8, back, true), Blocked);
            assert_eq!(tick(&mut w, 9, peak, false), Fire(Instruction::Market));
            assert_eq!(tick(&mut w, 10, back, false), Wait);
            assert_eq!(tick(&mut watch(rule(side)), 20, peak, false), Expired);
        }
    }
    #[test]
    fn permissions_and_fixed_limits() {
        let mut r = rule(Side::Ask);
        assert_eq!(
            r.resolve(Route::Paper, Product::Perpetual, Permission::NativeOnly),
            Err(Error::Unsupported)
        );
        r.trail = None;
        r.reference = Reference::Mark;
        r.expires = None;
        assert_eq!(
            r.resolve(
                Route::HyperliquidClient,
                Product::Perpetual,
                Permission::NativeOnly
            ),
            Ok(Mode::Native)
        );
        assert_eq!(
            r.resolve(Route::DeriveAlgo, Product::Option, Permission::AllowManaged),
            Err(Error::Unsupported)
        );
        r.kind = TriggerKind::StopLoss;
        r.exit = Instruction::Limit(95.into());
        assert_eq!(
            watch(r).observe(1, 1, 0, Reference::Mark, 100.into(), false),
            Fire(Instruction::Limit(95.into()))
        );
    }
}
