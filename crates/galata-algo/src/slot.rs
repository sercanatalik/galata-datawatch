//! **One wanted order, kept in place** (`add-algo-order-tracking`).
//!
//! An algo tells a [`Slot`] the order it wants, or that it wants none, and
//! steps it. The slot works out what to send: it places the order where it
//! holds none, cancels one that is no longer the wanted one, and places the
//! new one only once that cancel is confirmed. It never has two orders out.
//!
//! Like the [`Tracked`] order it holds, a slot is plain state: it sends only
//! inside [`Slot::step`], and reads the time only from the [`Ctx`] it is
//! handed.

use galata_wire::{Envelope, Num, Side};

use crate::algo::{Ctx, Instrument, Order};
use crate::sizing::{Touch, valid_price};
use crate::tracked::{End, Heard, Kept, Refusal, Settings, State, Stepped, Stuck, Tracked, names};

/// **The order a slot is to hold.**
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Want {
    price: Option<Num>,
    size: Num,
    reduce_only: bool,
}

impl Want {
    /// An order of `size` at `price`, which the algo has made a valid one.
    pub fn at(price: Num, size: Num) -> Want {
        Want {
            price: Some(price),
            size,
            reduce_only: false,
        }
    }

    /// An order of `size` that follows the slot's own side of the touch, as
    /// the slot's [`Follow`] setting says.
    pub fn at_touch(size: Num) -> Want {
        Want {
            price: None,
            size,
            reduce_only: false,
        }
    }

    /// Reducing only.
    pub fn reduce_only(mut self) -> Want {
        self.reduce_only = true;
        self
    }
}

/// **How a slot follows the touch.**
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Follow {
    /// How far from its own side of the touch the order rests, as a fraction
    /// of it: 0 is at the touch, and more is further from the market.
    pub distance: Num,
    /// The least time between two repricings of one order.
    pub every_micros: i64,
}

/// A slot's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotSettings {
    /// The stuck checks of the order it holds.
    pub orders: Settings,
    /// How far its order's price may be from the wanted one and stay, as a
    /// fraction of the wanted price. 0 by default: any difference moves it.
    pub price_tolerance: Num,
    /// How far its order's size may be from the wanted one and stay, while
    /// nothing of it has filled. 0 by default.
    pub size_tolerance: Num,
    /// How long it places nothing after a refusal, or an end it did not ask
    /// for. 30 seconds by default.
    pub wait_micros: i64,
    /// How an order wanted at the touch follows it. None by default: such a
    /// want is not placed.
    pub follow: Option<Follow>,
    /// The furthest from its own side of the touch it places, as a fraction
    /// of it. None by default: at any distance.
    pub reach: Option<Num>,
}

impl Default for SlotSettings {
    fn default() -> SlotSettings {
        SlotSettings {
            orders: Settings::default(),
            price_tolerance: Num::ZERO,
            size_tolerance: Num::ZERO,
            wait_micros: 30_000_000,
            follow: None,
            reach: None,
        }
    }
}

/// Why a slot cancelled its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// The wanted order is another: its price, size or reducing changed.
    Moved,
    /// No order is wanted.
    NotWanted,
    /// The wanted price left the slot's reach.
    OutOfReach,
    /// It was stuck: a stuck cancel, for the algo to count.
    Stuck(Stuck),
}

/// What a step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Did {
    /// Nothing.
    Nothing,
    /// The wanted order was placed.
    Placed,
    /// Its order was cancelled.
    Cancelled(Why),
    /// An unconfirmed cancel was sent again.
    CancelResent,
    /// Its order was asked to move to the touch.
    Amended,
    /// A cancel was never confirmed: the algo cancels all its orders
    /// ([`Ctx::cancel_all`]) and starts each of its slots over
    /// ([`Slot::start_over`]).
    GaveUp,
}

enum Wanted {
    Order(Num, Want),
    None(Why),
    /// What is wanted cannot be told now: no touch, or no terms.
    Unknown,
}

/// **One wanted order on one side of one instrument.**
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slot {
    instrument: Instrument,
    side: Side,
    settings: SlotSettings,
    want: Option<Want>,
    order: Option<Tracked>,
    kept: Kept,
    after: i64,
    priced_micros: i64,
    stuck_cancels: u64,
}

impl Slot {
    /// An empty slot.
    pub fn new(instrument: Instrument, side: Side, settings: SlotSettings) -> Slot {
        Slot {
            instrument,
            side,
            settings,
            want: None,
            order: None,
            kept: Kept::default(),
            after: i64::MIN,
            priced_micros: i64::MIN,
            stuck_cancels: 0,
        }
    }

    /// Its settings, to change.
    pub fn settings_mut(&mut self) -> &mut SlotSettings {
        &mut self.settings
    }

    /// **Tell it the order it is to hold**, or that it is to hold none.
    /// Nothing is sent until it is next stepped.
    pub fn want(&mut self, want: Option<Want>) {
        self.want = want;
    }

    /// **Take an open order found at a start** as its own, where the order
    /// is on its instrument and side and it holds none. Whether it took it.
    pub fn adopt(&mut self, found: &galata_wire::Order, now: i64) -> bool {
        if self.order.is_some()
            || found.side != self.side
            || !names(
                &self.instrument,
                found.instrument_venue.as_deref(),
                &found.market,
            )
        {
            return false;
        }
        self.order = Tracked::adopt(found, self.instrument.clone(), now);
        self.priced_micros = now;
        self.order.is_some()
    }

    /// The order it holds, where it holds one that has not ended.
    pub fn order(&self) -> Option<&Tracked> {
        self.order.as_ref()
    }

    /// Its ended orders, kept for their late fills.
    pub fn ended(&self) -> &[Tracked] {
        self.kept.orders()
    }

    /// How many stuck cancels it has sent, a give-up counted as one.
    pub fn stuck_cancels(&self) -> u64 {
        self.stuck_cancels
    }

    /// Until when it places nothing, after a refusal or an unasked end.
    pub fn waits_until(&self) -> i64 {
        self.after
    }

    /// Whether `id` is its live order's.
    pub fn holds(&self, id: &str) -> bool {
        self.order.as_ref().is_some_and(|o| o.is(id))
    }

    /// Set an ended order aside, and wait where the end was not asked for.
    fn settle(&mut self, now: i64) {
        let Some(end) = self.order.as_ref().and_then(Tracked::ended) else {
            return;
        };
        let order = self.order.take().expect("an ended order");
        let asked = order.cancels() > 0;
        let waits = match end {
            End::Filled | End::Unknown => false,
            End::Refused | End::GaveUp => true,
            End::Cancelled | End::Venue | End::Unanswered => !asked,
        };
        if waits {
            self.after = now + self.settings.wait_micros;
        }
        self.kept.keep(order);
    }

    /// **Hand it an account event.** A fill or update of its order is
    /// counted; a fill for an order of its that has ended is counted on that
    /// order, and answered as [`Heard::LateFill`].
    pub fn on_account(&mut self, envelope: &Envelope, now: i64) -> Heard {
        if let Some(order) = self.order.as_mut() {
            let heard = order.on_account(envelope, now);
            if heard.is_mine() {
                self.settle(now);
                return heard;
            }
        }
        self.kept.on_account(envelope, now)
    }

    /// **Hand it a refusal.** A refused order empties the slot and starts
    /// its wait. A refused cancel empties it without a wait: the order may
    /// still rest, and the venue's own update decides.
    pub fn on_refused(&mut self, client_order_id: &str, now: i64) -> Option<Refusal> {
        let refusal = self.order.as_mut()?.on_refused(client_order_id, now)?;
        self.settle(now);
        Some(refusal)
    }

    /// **Start over**, after the algo has cancelled all its orders: forget
    /// the order it holds, and place nothing for the wait.
    pub fn start_over(&mut self, now: i64) {
        if let Some(order) = self.order.take() {
            self.kept.keep(order);
        }
        self.after = now + self.settings.wait_micros;
    }

    fn wanted(&self, ctx: &Ctx, touch: Option<Touch>) -> Wanted {
        let Some(want) = self.want else {
            return Wanted::None(Why::NotWanted);
        };
        let own = touch.map(|t| t.own(self.side));
        let price = match (want.price, self.settings.follow, own) {
            (Some(price), _, _) => price,
            (None, Some(follow), Some(own)) => {
                let Some(terms) = ctx.terms(&self.instrument.venue, &self.instrument.ticker) else {
                    return Wanted::Unknown;
                };
                let priced = match self.side {
                    Side::Bid => valid_price(terms, own * (Num::ONE - follow.distance), false),
                    Side::Ask => valid_price(terms, own * (Num::ONE + follow.distance), true),
                };
                match priced {
                    Some(price) => price,
                    None => return Wanted::Unknown,
                }
            }
            (None, _, _) => return Wanted::Unknown,
        };
        if let Some(reach) = self.settings.reach {
            let Some(own) = own.filter(|own| *own > Num::ZERO) else {
                return Wanted::Unknown;
            };
            if (price - own).abs() > own * reach {
                return Wanted::None(Why::OutOfReach);
            }
        }
        Wanted::Order(price, want)
    }

    /// **Send a cancel for the order it holds**, whatever is wanted: for an
    /// algo that clears a side before it does something else. Nothing where
    /// it holds none or a cancel is already out; whether one was sent. The
    /// end it brings is one the slot asked for, so no wait follows it.
    pub fn cancel(&mut self, ctx: &mut Ctx) -> bool {
        self.order.as_mut().is_some_and(|order| order.cancel(ctx))
    }

    /// **The stuck checks alone**, with nothing placed or moved: what
    /// [`step`](Slot::step) does first. For an algo holding several slots
    /// that checks each before it brings any to its wanted order. Called
    /// again at the same instant, it does nothing more.
    pub fn check(&mut self, ctx: &mut Ctx, touch: Option<Touch>) -> Did {
        let now = ctx.now_micros();
        self.kept.prune(&self.settings.orders, now);
        let stepped = self
            .order
            .as_mut()
            .map(|order| order.step(ctx, &self.settings.orders, touch));
        let did = match stepped {
            Some(Stepped::StuckCancel(stuck)) => {
                self.stuck_cancels += 1;
                Did::Cancelled(Why::Stuck(stuck))
            }
            Some(Stepped::CancelResent) => Did::CancelResent,
            Some(Stepped::GaveUp) => {
                self.stuck_cancels += 1;
                Did::GaveUp
            }
            Some(Stepped::Nothing | Stepped::Ended) | None => Did::Nothing,
        };
        self.settle(now);
        did
    }

    /// **Bring its order to the wanted one.**
    ///
    /// `touch` is the instrument's, where the algo holds one. `position` is
    /// what the algo holds in the instrument, signed: while the algo is
    /// paused the slot places only an order that reduces it.
    pub fn step(&mut self, ctx: &mut Ctx, touch: Option<Touch>, position: Num) -> Did {
        let now = ctx.now_micros();
        let checked = self.check(ctx, touch);
        if checked != Did::Nothing {
            return checked;
        }
        let wanted = self.wanted(ctx, touch);
        let settings = self.settings;
        match self.order.as_mut() {
            Some(order) if order.state() == State::Cancelling => Did::Nothing,
            Some(order) => {
                let (price, want) = match wanted {
                    Wanted::Order(price, want) => (price, want),
                    Wanted::None(why) => {
                        order.cancel(ctx);
                        return Did::Cancelled(why);
                    }
                    Wanted::Unknown => return Did::Nothing,
                };
                let resized = order.filled() <= Num::ZERO
                    && (want.size - order.size()).abs() > settings.size_tolerance;
                if want.reduce_only != order.reduce_only() || resized {
                    order.cancel(ctx);
                    return Did::Cancelled(Why::Moved);
                }
                let at = order.amending().or(order.price()).unwrap_or(price);
                if (price - at).abs() <= price * settings.price_tolerance {
                    return Did::Nothing;
                }
                match (want.price, settings.follow) {
                    // Following the touch: repriced by an amendment, at most
                    // once an interval.
                    (None, Some(follow)) => {
                        if now - self.priced_micros >= follow.every_micros
                            && order.amend(ctx, price)
                        {
                            self.priced_micros = now;
                            return Did::Amended;
                        }
                        Did::Nothing
                    }
                    _ => {
                        order.cancel(ctx);
                        Did::Cancelled(Why::Moved)
                    }
                }
            }
            None => {
                let Wanted::Order(price, want) = wanted else {
                    return Did::Nothing;
                };
                if now < self.after {
                    return Did::Nothing;
                }
                if ctx.paused() {
                    let reduces = match self.side {
                        Side::Bid => position < Num::ZERO,
                        Side::Ask => position > Num::ZERO,
                    } && want.size <= position.abs();
                    if !reduces {
                        return Did::Nothing;
                    }
                }
                let (venue, ticker) = (&self.instrument.venue, &self.instrument.ticker);
                let order = match self.side {
                    Side::Bid => Order::limit_buy(venue, ticker, want.size, price),
                    Side::Ask => Order::limit_sell(venue, ticker, want.size, price),
                };
                let order = if want.reduce_only {
                    order.reduce_only()
                } else {
                    order
                };
                self.order = Some(Tracked::place(ctx, order));
                self.priced_micros = now;
                Did::Placed
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::{Intent, Pricing};
    use crate::testing::{Rig, cancelled, fill, instrument, n, placed, priced, resting, update};

    struct Bench {
        rig: Rig,
        slot: Slot,
        touch: Option<Touch>,
        position: Num,
    }

    impl Bench {
        fn new(side: Side, settings: SlotSettings) -> Bench {
            Bench {
                rig: Rig::new(),
                slot: Slot::new(instrument(), side, settings),
                touch: None,
                position: Num::ZERO,
            }
        }

        fn buying() -> Bench {
            Bench::new(Side::Bid, SlotSettings::default())
        }

        fn want(&mut self, price: &str, size: &str) {
            self.slot.want(Some(Want::at(n(price), n(size))));
        }

        fn touch(&mut self, bid: &str, ask: &str) {
            self.touch = Some(Touch::new(n(bid), n(ask)));
        }

        fn step(&mut self) -> (Did, Vec<Intent>) {
            let (slot, touch, position) = (&mut self.slot, self.touch, self.position);
            self.rig.run(|ctx| slot.step(ctx, touch, position))
        }

        fn id(&self) -> String {
            self.slot.order().expect("an order").id().to_string()
        }

        fn hear(&mut self, envelope: Envelope) -> Heard {
            self.slot.on_account(&envelope, self.rig.now)
        }

        /// Want, step, and have the venue acknowledge the order.
        fn rest(&mut self, price: &str, size: &str) -> String {
            self.want(price, size);
            assert_eq!(self.step().0, Did::Placed);
            let id = self.id();
            self.hear(update(&id, "open"));
            id
        }
    }

    fn limit(order: &Order) -> (Side, Num, Num) {
        match order.pricing {
            Pricing::Limit(price) => (order.side, order.size, price),
            Pricing::Market => panic!("a slot rests limits"),
        }
    }

    #[test]
    fn the_stuck_checks_alone_place_nothing() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        // Nothing held: the checks do nothing, and place nothing.
        let (slot, touch) = (&mut bench.slot, bench.touch);
        let (did, sent) = bench.rig.run(|ctx| slot.check(ctx, touch));
        assert_eq!((did, sent.len()), (Did::Nothing, 0));
        // An order never acknowledged is cancelled by them, once: the step
        // after, at the same instant, sends nothing more.
        assert_eq!(bench.step().0, Did::Placed);
        let id = bench.id();
        bench.rig.after(30);
        let (slot, touch) = (&mut bench.slot, bench.touch);
        let (did, sent) = bench.rig.run(|ctx| slot.check(ctx, touch));
        assert_eq!(did, Did::Cancelled(Why::Stuck(Stuck::Unacknowledged)));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        let (did, sent) = bench.step();
        assert_eq!((did, sent.len()), (Did::Nothing, 0));
        assert_eq!(bench.slot.stuck_cancels(), 1);
    }

    #[test]
    fn a_cancel_the_algo_asks_for_is_followed_by_no_wait() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        let slot = &mut bench.slot;
        let (sent_one, sent) = bench.rig.run(|ctx| slot.cancel(ctx));
        assert!(sent_one);
        assert_eq!(cancelled(&sent), [id.as_str()]);
        // A second is not sent while the first is out.
        let slot = &mut bench.slot;
        assert!(!bench.rig.run(|ctx| slot.cancel(ctx)).0);
        // Its end was asked for: the wanted order is placed again at once.
        bench.hear(update(&id, "cancelled"));
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn the_first_order() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        let orders = placed(&sent);
        assert_eq!(orders.len(), 1);
        assert_eq!(limit(orders[0]), (Side::Bid, n("2"), n("100")));
        assert!(!orders[0].reduce_only);
        // Stepped again, it holds the order and sends nothing.
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn the_want_moves_and_is_replaced_on_confirmation() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.want("101", "2");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::Moved));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        assert!(placed(&sent).is_empty());
        // Until the cancel is confirmed, nothing is placed.
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        assert_eq!(
            bench.hear(update(&id, "cancelled")),
            Heard::Ended(End::Cancelled)
        );
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        assert_eq!(limit(placed(&sent)[0]), (Side::Bid, n("2"), n("101")));
    }

    #[test]
    fn wanting_none_cancels_and_places_nothing_after() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.slot.want(None);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::NotWanted));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        bench.hear(update(&id, "cancelled"));
        bench.rig.after(120);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        assert!(bench.slot.order().is_none());
    }

    #[test]
    fn an_order_within_tolerance_stays() {
        let mut bench = Bench::new(
            Side::Bid,
            SlotSettings {
                price_tolerance: n("0.001"),
                size_tolerance: n("0.5"),
                ..SlotSettings::default()
            },
        );
        bench.rest("100.00", "2");
        bench.want("100.05", "2.4");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Past the price tolerance, it moves.
        bench.want("100.2", "2");
        assert_eq!(bench.step().0, Did::Cancelled(Why::Moved));
    }

    #[test]
    fn an_order_filled_in_part_is_not_cancelled_for_its_size() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "3");
        assert_eq!(bench.hear(fill(&id, "bid", "100", "1")), Heard::Fill);
        bench.want("100", "2");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Unfilled, a size that far off is replaced.
        let mut bench = Bench::buying();
        bench.rest("100", "3");
        bench.want("100", "2");
        assert_eq!(bench.step().0, Did::Cancelled(Why::Moved));
    }

    #[test]
    fn a_refusal_starts_the_wait() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        bench.step();
        let id = bench.id();
        assert_eq!(
            bench.slot.on_refused(&id, bench.rig.now),
            Some(Refusal::Order)
        );
        bench.rig.after(5);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // After the wait, the wanted order is placed.
        bench.rig.after(26);
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn an_end_it_did_not_ask_for_starts_the_wait() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.hear(update(&id, "cancelled"));
        bench.rig.after(29);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        bench.rig.after(1);
        assert_eq!(bench.step().0, Did::Placed);
        // A fill is an end the slot wants: no wait.
        let id = bench.id();
        bench.hear(update(&id, "filled"));
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn a_refused_cancel_empties_the_slot_without_a_wait() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.want("101", "2");
        bench.step();
        assert_eq!(
            bench.slot.on_refused(&id, bench.rig.now),
            Some(Refusal::Cancel)
        );
        assert!(bench.slot.order().is_none());
        assert_eq!(bench.step().0, Did::Placed);
        // What became of the old order is the venue's to say, and counted.
        assert_eq!(bench.hear(fill(&id, "bid", "100", "2")), Heard::LateFill);
        assert_eq!(bench.slot.ended()[0].filled(), n("2"));
    }

    #[test]
    fn refused_on_every_market_event_it_asks_at_most_twice_a_minute() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        let mut asked = 0;
        // Five market events a second, for a minute.
        for _ in 0..300 {
            if bench.step().0 == Did::Placed {
                asked += 1;
                let id = bench.id();
                bench.slot.on_refused(&id, bench.rig.now);
            }
            bench.rig.now += 200_000;
        }
        assert_eq!(asked, 2);
    }

    #[test]
    fn paused_it_asks_only_for_an_order_that_reduces() {
        // Long 2 and wanting a buy: nothing.
        let mut bench = Bench::buying();
        bench.rig.paused = true;
        bench.position = n("2");
        bench.want("100", "1");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Long 2 and wanting a sell of 1: placed.
        let mut bench = Bench::new(Side::Ask, SlotSettings::default());
        bench.rig.paused = true;
        bench.position = n("2");
        bench.want("101", "1");
        assert_eq!(bench.step().0, Did::Placed);
        // A sell of more than is held would open a short: nothing.
        let mut bench = Bench::new(Side::Ask, SlotSettings::default());
        bench.rig.paused = true;
        bench.position = n("2");
        bench.want("101", "3");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn paused_it_still_cancels() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.rig.paused = true;
        bench.slot.want(None);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::NotWanted));
        assert_eq!(cancelled(&sent), [id.as_str()]);
    }

    fn following(every: i64) -> Bench {
        Bench::new(
            Side::Bid,
            SlotSettings {
                follow: Some(Follow {
                    distance: Num::ZERO,
                    every_micros: every * 1_000_000,
                }),
                ..SlotSettings::default()
            },
        )
    }

    fn amended(sent: &[Intent]) -> Vec<Num> {
        sent.iter()
            .filter_map(|i| match i {
                Intent::Amend { price, .. } => *price,
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_following_slot_is_repriced_once_an_interval() {
        let mut bench = following(60);
        bench.touch("100", "100.5");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        assert_eq!(limit(placed(&sent)[0]), (Side::Bid, n("1"), n("100")));
        let id = bench.id();
        bench.hear(update(&id, "open"));
        // The bid moves to 101, then to 102 ten seconds later: nothing yet.
        bench.rig.after(20);
        bench.touch("101", "101.5");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        bench.rig.after(10);
        bench.touch("102", "102.5");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Sixty seconds after it was priced: one amendment, to the bid now.
        bench.rig.after(30);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Amended);
        assert_eq!(amended(&sent), [n("102")]);
        assert!(cancelled(&sent).is_empty() && placed(&sent).is_empty());
        // And no second one for the same price.
        bench.rig.after(120);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn an_amendment_not_yet_confirmed_reads_at_the_old_price() {
        let mut bench = following(60);
        bench.touch("101", "101.5");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        bench.step();
        let id = bench.id();
        bench.hear(update(&id, "open"));
        bench.rig.after(60);
        bench.touch("102", "102.5");
        assert_eq!(bench.step().0, Did::Amended);
        assert_eq!(bench.slot.order().unwrap().price(), Some(n("101")));
        bench.hear(priced(&id, "open", "102"));
        assert_eq!(bench.slot.order().unwrap().price(), Some(n("102")));
    }

    #[test]
    fn a_following_slot_rests_a_stated_distance_from_the_touch() {
        let mut bench = Bench::new(
            Side::Ask,
            SlotSettings {
                follow: Some(Follow {
                    distance: n("0.01"),
                    every_micros: 0,
                }),
                ..SlotSettings::default()
            },
        );
        bench.touch("99.5", "100");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        let (_, sent) = bench.step();
        assert_eq!(limit(placed(&sent)[0]), (Side::Ask, n("1"), n("101")));
        // With no touch, or no follow setting, such a want is not placed.
        let mut bench = following(60);
        bench.slot.want(Some(Want::at_touch(n("1"))));
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        let mut bench = Bench::buying();
        bench.touch("100", "100.5");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn a_slot_places_only_within_reach_of_the_touch() {
        let mut bench = Bench::new(
            Side::Bid,
            SlotSettings {
                reach: Some(n("0.02")),
                ..SlotSettings::default()
            },
        );
        // Wanting a buy 5% below the bid: nothing.
        bench.touch("100", "100.5");
        bench.want("95", "1");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // The bid falls until the want is 1.5% below it: placed.
        bench.touch("96.4", "96.9");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        assert_eq!(limit(placed(&sent)[0]), (Side::Bid, n("1"), n("95")));
        // The bid rises away again: cancelled.
        let id = bench.id();
        bench.hear(update(&id, "open"));
        bench.touch("100", "100.5");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::OutOfReach));
        assert_eq!(cancelled(&sent), [id.as_str()]);
    }

    #[test]
    fn a_stuck_order_is_cancelled_and_counted() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        bench.step();
        let id = bench.id();
        bench.rig.after(31);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::Stuck(Stuck::Unacknowledged)));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        assert_eq!(bench.slot.stuck_cancels(), 1);
        // Unconfirmed: sent again twice, then given up.
        bench.rig.after(31);
        assert_eq!(bench.step().0, Did::CancelResent);
        bench.rig.after(31);
        assert_eq!(bench.step().0, Did::CancelResent);
        bench.rig.after(31);
        assert_eq!(bench.step(), (Did::GaveUp, vec![]));
        assert_eq!(bench.slot.stuck_cancels(), 2);
        // The algo cancels all and starts over; the slot waits.
        bench.slot.start_over(bench.rig.now);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        bench.rig.after(30);
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn nothing_is_sent_between_calls() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        bench.step();
        let sent = bench.rig.sent.len();
        // Stuck, and the algo handed nothing: no cancel until its next call.
        bench.rig.after(300);
        assert_eq!(bench.rig.sent.len(), sent);
        assert_eq!(
            bench.step().0,
            Did::Cancelled(Why::Stuck(Stuck::Unacknowledged))
        );
    }

    #[test]
    fn a_start_takes_the_order_it_finds() {
        let mut bench = Bench::buying();
        let found = resting("a1-old-3", "bid", "100", "5", "3");
        assert!(bench.slot.adopt(&found, bench.rig.now));
        assert_eq!(bench.slot.order().unwrap().filled(), n("2"));
        // The same want: it stays, and nothing is sent.
        bench.want("100", "5");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // An order on the other side is not its.
        let mut asks = Bench::new(Side::Ask, SlotSettings::default());
        assert!(!asks.slot.adopt(&found, asks.rig.now));
        // Nor a second one.
        assert!(!bench.slot.adopt(&found, bench.rig.now));
    }

    /// A small repeatable generator.
    struct Draws(u64);

    impl Draws {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % below
        }
    }

    /// Drive a slot with wants, steps and a venue that answers, for a seed;
    /// everything it sent. Checks at each step that the venue holds at most
    /// one of its orders.
    fn drive(seed: u64) -> Vec<Intent> {
        let mut bench = Bench::new(
            Side::Bid,
            SlotSettings {
                price_tolerance: n("0.001"),
                ..SlotSettings::default()
            },
        );
        let mut draws = Draws(seed);
        // The venue's truth: the orders placed and not ended.
        let mut out: Vec<String> = Vec::new();
        for _ in 0..600 {
            match draws.next(9) {
                0 => bench.slot.want(None),
                1 | 2 => {
                    let price = 100 + draws.next(4);
                    let size = 1 + draws.next(2);
                    bench.want(&price.to_string(), &size.to_string());
                }
                3 => {
                    // The venue acknowledges, or confirms a cancel.
                    if let Some(order) = bench.slot.order().cloned() {
                        let id = order.id().to_string();
                        if order.state() == State::Cancelling {
                            bench.hear(update(&id, "cancelled"));
                            out.retain(|o| *o != id);
                        } else {
                            bench.hear(update(&id, "open"));
                        }
                    }
                }
                4 => {
                    // A fill in part, or in full.
                    if let Some(id) = bench.slot.order().map(|o| o.id().to_string()) {
                        bench.hear(fill(&id, "bid", "100", "0.5"));
                        if draws.next(2) == 0 {
                            bench.hear(update(&id, "filled"));
                            out.retain(|o| *o != id);
                        }
                    }
                }
                5 => {
                    // The venue ends it unasked, or refuses it unacknowledged.
                    if let Some(order) = bench.slot.order().cloned() {
                        let id = order.id().to_string();
                        if order.state() == State::Sent {
                            bench.slot.on_refused(&id, bench.rig.now);
                        } else {
                            bench.hear(update(&id, "cancelled"));
                        }
                        out.retain(|o| *o != id);
                    }
                }
                6 => {
                    // Time passes, on a venue that answers: an order is
                    // acknowledged and a cancel confirmed before it does, so
                    // none is given up while the venue still holds it.
                    if let Some(order) = bench.slot.order().cloned() {
                        let id = order.id().to_string();
                        match order.state() {
                            State::Cancelling => {
                                bench.hear(update(&id, "cancelled"));
                                out.retain(|o| *o != id);
                            }
                            State::Sent => {
                                bench.hear(update(&id, "open"));
                            }
                            _ => {}
                        }
                    }
                    bench.rig.after(1 + draws.next(20) as i64);
                }
                _ => {
                    let (_, sent) = bench.step();
                    for intent in &sent {
                        if let Intent::Place {
                            client_order_id, ..
                        } = intent
                        {
                            out.push(client_order_id.clone());
                        }
                    }
                    assert!(out.len() <= 1, "two orders out: {out:?}");
                }
            }
        }
        bench.rig.sent
    }

    #[test]
    fn no_sequence_of_inputs_leaves_two_orders_out() {
        let mut placed_any = false;
        for seed in 0..200 {
            let sent = drive(seed);
            placed_any |= !placed(&sent).is_empty();
        }
        assert!(placed_any);
    }

    #[test]
    fn the_same_inputs_and_times_send_the_same_orders() {
        for seed in [3, 77, 1_234] {
            let (first, second) = (drive(seed), drive(seed));
            assert!(!first.is_empty());
            // The same orders, amendments and cancels, under the same ids.
            assert_eq!(first, second);
        }
    }
}
