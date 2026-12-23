//! Declarative execution entry points for the runner and replay.
use crate::{
    algo::{Ctx, Order},
    sizing::Touch,
    slot::{Did, Slot, Want, Why},
    target::{Moved, Target},
};
use galata_wire::Num;
use serde::{Deserialize, Serialize};

impl Ctx<'_> {
    /// Replace the strategy's complete quote set on its chosen refresh cycle.
    pub fn replace_quotes(&mut self, orders: impl IntoIterator<Item = Order>) {
        self.cancel_all();
        for order in orders {
            self.place(order);
        }
    }
    /// Set a desired quote and return its transition.
    pub fn quote(
        &mut self,
        slot: &mut Slot,
        want: Option<Want>,
        touch: Option<Touch>,
        position: Num,
    ) -> Did {
        slot.want(want);
        let did = slot.step(self, touch, position);
        if did == Did::GaveUp {
            self.cancel_all();
            slot.start_over(self.now_micros());
        }
        did
    }
    /// Check a whole quote pair before issuing either side.
    pub fn maintain(
        &mut self,
        slots: [Option<&mut Slot>; 2],
        touch: Option<Touch>,
        counter: &str,
    ) -> bool {
        let mut slots = slots;
        let mut reset = false;
        for slot in slots.iter_mut().flatten() {
            match slot.check(self, touch) {
                Did::Cancelled(Why::Stuck(_)) => self.count(counter),
                Did::GaveUp => reset = true,
                _ => {}
            }
        }
        if reset {
            self.cancel_all();
            self.count(counter);
            for slot in slots.into_iter().flatten() {
                slot.start_over(self.now_micros());
            }
        }
        !reset
    }
    /// Adopt a resting quote once and withdraw surplus orders.
    pub fn restore_quote(&mut self, slot: Option<&mut Slot>, order: &galata_wire::Order) {
        if !slot.is_some_and(|s| s.adopt(order, self.now_micros()))
            && let Some(id) = &order.client_id
        {
            self.cancel(id);
        }
    }
    /// Desired signed exposure, or no active target.
    pub fn exposure(
        &mut self,
        target: &mut Target,
        wanted: Option<Num>,
        position: Num,
        touch: Option<Touch>,
    ) -> Moved {
        target.set(wanted);
        target.step(self, position, touch)
    }
    /// Only withdraw quotes if a close can actually be formed.
    pub fn close_position(
        &mut self,
        target: &mut Target,
        slots: [Option<&mut Slot>; 2],
        position: Num,
        touch: Option<Touch>,
    ) -> bool {
        target.close();
        if target.next(self, position, touch).is_err() {
            return false;
        }
        for slot in slots.into_iter().flatten() {
            slot.cancel(self);
        }
        target.step(self, position, touch);
        true
    }
    /// Observe an immediate close until its final fill window passes.
    pub fn close_elapsed(
        &mut self,
        target: Option<&mut Target>,
        position: Num,
        touch: Option<Touch>,
        since: i64,
        timeout: i64,
    ) -> bool {
        if let Some(t) = target.filter(|t| t.order().is_some()) {
            t.step(self, position, touch);
            if t.order().is_some() {
                return false;
            }
        }
        self.now_micros().saturating_sub(since) >= timeout
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Pending {
    id: String,
    venue: Option<String>,
    seen: bool,
}
impl Pending {
    fn matches(&self, id: &str) -> bool {
        self.id == id || self.venue.as_deref() == Some(id)
    }
}
/// Outstanding withdrawals during a position resync.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Withdrawals {
    pending: Vec<Pending>,
    since: i64,
    attempts: u32,
}
impl Withdrawals {
    /// Reserve an order once by either id.
    pub fn include(&mut self, id: &str, venue: Option<&str>, seen: bool) {
        if let Some(p) = self.pending.iter_mut().find(|p| p.matches(id)) {
            p.seen |= seen;
            if let Some(v) = venue {
                p.venue = Some(v.into());
            }
        } else {
            self.pending.push(Pending {
                id: id.into(),
                venue: venue.map(Into::into),
                seen,
            });
        }
    }
    /// Send initial cancellations and return their count.
    pub fn start(&mut self, ctx: &mut Ctx) -> usize {
        self.attempts = 0;
        self.send(ctx);
        self.pending.len()
    }
    fn send(&mut self, ctx: &mut Ctx) {
        for p in &self.pending {
            ctx.cancel(&p.id);
        }
        self.since = ctx.now_micros();
        self.attempts = self.attempts.saturating_add(1);
    }
    /// Preserve the runner's retry policy for orders never observed resting.
    pub fn waiting(&mut self, ctx: &mut Ctx, timeout: i64) -> bool {
        if !self.pending.is_empty() && ctx.now_micros().saturating_sub(self.since) >= timeout {
            if self.attempts >= 2 {
                self.pending.retain(|p| p.seen);
            }
            self.send(ctx);
        }
        !self.pending.is_empty()
    }
    /// Fold an order update.
    pub fn update(&mut self, id: &str, venue: &str, resting: bool) {
        if !resting {
            self.pending.retain(|p| !p.matches(id));
        } else if self.pending.iter().any(|p| p.matches(id)) {
            self.include(id, Some(venue), true);
        }
    }
    /// A refused placement cannot have rested unless the venue says so.
    pub fn refused(&mut self, id: &str) {
        self.pending.retain(|p| p.seen || !p.matches(id));
    }
    /// Reconcile a complete instrument snapshot, withdrawing newly observed orders.
    pub fn reconcile(&mut self, ctx: &mut Ctx, open: &[(&str, &str)]) {
        self.pending
            .retain(|p| !p.seen || open.iter().any(|(id, _)| p.matches(id)));
        for &(id, venue) in open {
            if !self.pending.iter().any(|p| p.matches(id)) {
                ctx.cancel(id);
            }
            self.include(id, Some(venue), true);
        }
    }
}
