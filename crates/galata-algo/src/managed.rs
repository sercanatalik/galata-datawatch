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
            if !ctx.registry.owned(&p.id) {
                ctx.cancel(&p.id);
            }
        }
        self.since = ctx.now_micros();
        self.attempts = self.attempts.saturating_add(1);
    }
    /// Preserve the runner's retry policy for orders never observed resting.
    pub fn waiting(&mut self, ctx: &mut Ctx, timeout: i64) -> bool {
        if !self.pending.is_empty() && ctx.now_micros().saturating_sub(self.since) >= timeout {
            if self.attempts >= 2 {
                self.pending.retain(|p| p.seen || ctx.registry.owned(&p.id));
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

use crate::{
    Instrument,
    slot::SlotSettings,
    target::TargetSettings,
    tracked::{Heard, Refusal, State, Tracked},
};
use galata_wire::{Envelope, Side};

/// Opaque reference valid in this running core. All mutation stays with the runner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handle(usize);

#[derive(Default, Clone, Debug)]
pub(crate) struct Registry(Vec<InstrumentState>, std::collections::BTreeSet<String>);

#[derive(Clone, Debug)]
struct InstrumentState {
    instrument: Instrument,
    slots: [Option<Slot>; 2],
    target: Option<Target>,
    heard: [Heard; 3],
    refused: [Option<Refusal>; 2],
    ended_side: Option<(Side, bool)>,
}

fn index(side: Side) -> usize {
    usize::from(side == Side::Ask)
}

impl Registry {
    pub(crate) fn owned(&self, id: &str) -> bool {
        self.1.contains(id)
    }
    pub(crate) fn delegate(&mut self, id: String) {
        self.1.insert(id);
    }
    /// The executor gave the cancellation up: the runner's timer resumes.
    pub(crate) fn reclaim(&mut self, id: &str) {
        self.1.remove(id);
    }
    fn handle(&mut self, instrument: &Instrument) -> Handle {
        if let Some(n) = self.0.iter().position(|s| s.instrument == *instrument) {
            return Handle(n);
        }
        let n = self.0.len();
        self.0.push(InstrumentState {
            instrument: instrument.clone(),
            slots: [None, None],
            target: None,
            heard: [Heard::NotMine; 3],
            refused: [None; 2],
            ended_side: None,
        });
        Handle(n)
    }

    pub(crate) fn account(&mut self, event: &Envelope, now: i64) {
        if let galata_wire::Event::OrderUpdate(o) = &event.event
            && matches!(
                o.status.as_deref(),
                Some("cancelled" | "canceled" | "filled" | "expired" | "rejected")
            )
            && let Some(id) = &o.client_id
        {
            self.1.remove(id);
        }
        for inst in &mut self.0 {
            inst.ended_side = None;
            for (i, slot) in inst.slots.iter_mut().enumerate() {
                let Some(slot) = slot else { continue };
                let prior = slot.order().map(Tracked::state);
                inst.heard[i] = slot.on_account(event, now);
                if prior.is_some() && slot.order().is_none() {
                    inst.ended_side = Some((slot.side(), prior == Some(State::Cancelling)));
                }
            }
            if let Some(target) = inst.target.as_mut() {
                inst.heard[2] = target.on_account(event, now);
            }
        }
    }

    pub(crate) fn refused(&mut self, id: &str, now: i64) {
        self.1.remove(id);
        for inst in &mut self.0 {
            for (i, slot) in inst.slots.iter_mut().enumerate() {
                inst.refused[i] = slot.as_mut().and_then(|s| s.on_refused(id, now));
            }
            if let Some(t) = inst.target.as_mut() {
                t.on_refused(id, now);
            }
        }
    }
}

impl Handle {
    /// Current order on a side.
    pub fn resting<'a>(self, ctx: &'a Ctx, side: Side) -> Option<&'a Tracked> {
        ctx.registry.0[self.0].slots[index(side)].as_ref()?.order()
    }
    /// Most recent closing order, including a just-completed IOC.
    pub fn closing<'a>(self, ctx: &'a Ctx) -> Option<&'a Tracked> {
        let t = ctx.registry.0[self.0].target.as_ref()?;
        t.order().or_else(|| t.ended().last())
    }
    /// Quote observation in the current account callback.
    pub fn quote_event(self, ctx: &Ctx, side: Side) -> Heard {
        ctx.registry.0[self.0].heard[index(side)]
    }
    /// Target observation in the current account callback.
    pub fn target_event(self, ctx: &Ctx) -> Heard {
        ctx.registry.0[self.0].heard[2]
    }
    /// Side, whether cancellation was pending, and the final order.
    pub fn ended_quote<'a>(self, ctx: &'a Ctx) -> Option<(Side, bool, &'a Tracked)> {
        let state = &ctx.registry.0[self.0];
        let (side, cancelling) = state.ended_side?;
        Some((
            side,
            cancelling,
            state.slots[index(side)].as_ref()?.ended().last()?,
        ))
    }
    /// Whether the refusal callback concerns a cancellation.
    pub fn cancel_refused(self, ctx: &Ctx) -> bool {
        ctx.registry.0[self.0]
            .refused
            .contains(&Some(Refusal::Cancel))
    }
    fn edit<R>(self, ctx: &mut Ctx, f: impl FnOnce(&mut InstrumentState, &mut Ctx) -> R) -> R {
        let mut instruments = std::mem::take(&mut ctx.registry.0);
        let result = f(&mut instruments[self.0], ctx);
        ctx.registry.0 = instruments;
        result
    }
    /// Submit the desired quote, with optional price and size tolerances.
    pub fn quote(
        self,
        ctx: &mut Ctx,
        side: Side,
        want: Option<Want>,
        touch: Option<Touch>,
        held: Num,
        tolerance: Option<(Num, Num)>,
    ) -> Did {
        self.edit(ctx, |state, ctx| {
            let slot = state.slots[index(side)].as_mut().expect("registered side");
            if let Some((price, size)) = tolerance {
                slot.settings_mut().price_tolerance = price;
                slot.settings_mut().size_tolerance = size;
            }
            ctx.quote(slot, want, touch, held)
        })
    }
    /// Maintain both sides together.
    pub fn maintain(self, ctx: &mut Ctx, touch: Option<Touch>, counter: &str) -> bool {
        self.edit(ctx, |state, ctx| {
            ctx.maintain(state.slots.each_mut().map(Option::as_mut), touch, counter)
        })
    }
    /// Reattach a resting order. Reobserving an owned order is a no-op.
    pub fn adopt(self, ctx: &mut Ctx, order: &galata_wire::Order) {
        self.edit(ctx, |state, ctx| {
            let slot = state.slots[index(order.side)].as_mut();
            if let Some(s) = slot.as_ref()
                && order.client_id.as_deref().is_some_and(|id| s.holds(id))
            {
                return;
            }
            ctx.restore_quote(slot, order);
        })
    }
    /// Declare desired signed exposure.
    pub fn exposure(
        self,
        ctx: &mut Ctx,
        wanted: Option<Num>,
        position: Num,
        touch: Option<Touch>,
    ) -> Moved {
        self.edit(ctx, |state, ctx| {
            ctx.exposure(
                state.target.as_mut().expect("registered target"),
                wanted,
                position,
                touch,
            )
        })
    }
    /// Close toward zero, withdrawing both quotes when a close is possible.
    pub fn close(
        self,
        ctx: &mut Ctx,
        position: Num,
        touch: Option<Touch>,
        market: bool,
        worst: Num,
    ) -> bool {
        self.edit(ctx, |state, ctx| {
            let target = state.target.as_mut().expect("registered target");
            target.settings_mut().market = market;
            target.settings_mut().worst = worst;
            ctx.close_position(
                target,
                state.slots.each_mut().map(Option::as_mut),
                position,
                touch,
            )
        })
    }
    /// Check whether the close has finished its observation window.
    pub fn close_elapsed(
        self,
        ctx: &mut Ctx,
        position: Num,
        touch: Option<Touch>,
        since: i64,
        timeout: i64,
    ) -> bool {
        self.edit(ctx, |state, ctx| {
            ctx.close_elapsed(state.target.as_mut(), position, touch, since, timeout)
        })
    }
    /// Retire controllers after all their identifiers have moved to resync withdrawals.
    pub fn resync(self, ctx: &mut Ctx) {
        let state = &mut ctx.registry.0[self.0];
        state.slots = [None, None];
        state.target = None;
    }
}

impl Ctx<'_> {
    /// Register once or reconnect to this instrument's existing quote controller.
    pub fn managed_quote(
        &mut self,
        instrument: &Instrument,
        side: Side,
        settings: SlotSettings,
    ) -> Handle {
        let h = self.registry.handle(instrument);
        self.registry.0[h.0].slots[index(side)]
            .get_or_insert_with(|| Slot::new(instrument.clone(), side, settings));
        h
    }
    /// Register once or reconnect to this instrument's exposure controller.
    pub fn managed_target(&mut self, instrument: &Instrument, settings: TargetSettings) -> Handle {
        let h = self.registry.handle(instrument);
        self.registry.0[h.0]
            .target
            .get_or_insert_with(|| Target::new(instrument.clone(), settings));
        h
    }
}

#[cfg(test)]
mod ownership_tests {
    use super::Registry;
    use crate::testing::named;

    /// The executor owns a cancel until the order ends, the cancel is
    /// refused, or the executor releases it; an open update keeps it.
    #[test]
    fn a_terminal_update_hands_an_owned_cancel_back() {
        for status in ["cancelled", "canceled", "filled", "expired", "rejected"] {
            let mut registry = Registry::default();
            registry.delegate("a".into());
            registry.account(&named("a", "v-a", "open"), 0);
            assert!(registry.owned("a"), "{status}");
            registry.account(&named("a", "v-a", status), 0);
            assert!(!registry.owned("a"), "{status}");
        }
        let mut registry = Registry::default();
        registry.delegate("a".into());
        registry.refused("a", 0);
        assert!(!registry.owned("a"));
        registry.delegate("a".into());
        registry.reclaim("a");
        registry.reclaim("a");
        assert!(!registry.owned("a"));
    }
}
