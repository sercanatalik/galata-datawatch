//! **A position brought to a size the algo names**
//! (`add-algo-order-tracking`): one operation that closes a position (a
//! target of zero) and hedges one (a target the algo computes).
//!
//! A [`Target`] sends one immediate-or-cancel order at a time toward the
//! difference between the position the algo states and the position it
//! wants. **The position is the account's, never a sum of fills**: the algo
//! reads it from its position set ([`Held`]) and hands it to each step.

use galata_wire::{Envelope, Event, Kind, Num, Side};

use crate::algo::{Book, Ctx, Instrument, Order, TimeInForce};
use crate::sizing::{NoOrder, Touch, floor_size, order_size, valid_price};
use crate::tracked::{End, Heard, Kept, Refusal, Settings, Tracked, names};

/// **A position as the account states it**: its size, signed, and its
/// average entry where the account states one. Flat where the account holds
/// no row for the instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Held {
    /// The position, signed: negative is short.
    pub size: Num,
    /// Its average entry.
    pub entry: Option<Num>,
}

impl Held {
    /// The position in `instrument` among `positions`.
    pub fn among<'a>(
        positions: impl IntoIterator<Item = &'a galata_wire::Position>,
        instrument: &Instrument,
    ) -> Held {
        positions
            .into_iter()
            .find(|p| names(instrument, p.instrument_venue.as_deref(), p.ticker.as_str()))
            .map(|p| Held {
                size: p.size,
                entry: p.entry_price,
            })
            .unwrap_or_default()
    }

    /// The position in `instrument` in the book handed at a start.
    pub fn in_book(book: &Book, instrument: &Instrument) -> Held {
        Held::among(book.positions(), instrument)
    }

    /// The position in `instrument` in an account event, where the event is
    /// the account's position set; `None` for any other event.
    pub fn in_set(envelope: &Envelope, instrument: &Instrument) -> Option<Held> {
        match &envelope.event {
            Event::StateSet(set) if set.kind == Kind::Positions => Some(Held::among(
                set.rows.iter().filter_map(|row| match row {
                    Event::Position(p) => Some(p),
                    _ => None,
                }),
                instrument,
            )),
            _ => None,
        }
    }
}

/// A target's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TargetSettings {
    /// When its order is unheard of for too long.
    pub orders: Settings,
    /// The least difference worth an order, in the instrument's unit. 0 by
    /// default: any difference of at least the minimum size.
    pub band: Num,
    /// How far through the touch its limit is set, as a fraction of the
    /// touch: what one order may give up. 2% by default.
    pub worst: Num,
    /// Whether to send a market order in place of a limit, for a venue that
    /// takes one. No by default.
    pub market: bool,
    /// How long it sends nothing after its order is refused, or ends with
    /// nothing filled. 30 seconds by default.
    pub wait_micros: i64,
    /// How long it sends nothing after any order of its ends, filled or
    /// not: the least time between two parts of one move. 0 by default: the
    /// next part follows as soon as the account states the position.
    pub rest_micros: i64,
}

impl Default for TargetSettings {
    fn default() -> TargetSettings {
        TargetSettings {
            orders: Settings::default(),
            band: Num::ZERO,
            worst: Num::new(2, 2),
            market: false,
            wait_micros: 30_000_000,
            rest_micros: 0,
        }
    }
}

/// What a step did, or why it sent nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moved {
    /// An order was sent.
    Sent,
    /// No target is set.
    Idle,
    /// The position is at its target, within the band.
    AtTarget,
    /// An order it sent has not ended.
    InFlight,
    /// It waits, after a refusal or an order that filled nothing.
    Waiting,
    /// Its last order filled, and the account has not yet stated the
    /// position after it.
    AwaitingPosition,
    /// The algo holds no touch to price against.
    NoTouch,
    /// The runner holds no terms for the instrument.
    NoTerms,
    /// The difference cannot be an order, and why: no valid price at or
    /// beyond the worst price, or a size below a minimum.
    NoOrder(NoOrder),
}

/// **One instrument's position, brought to a target.**
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    instrument: Instrument,
    settings: TargetSettings,
    target: Option<Num>,
    order: Option<Tracked>,
    kept: Kept,
    after: i64,
    /// The position stated when its order was sent.
    sent_at: Num,
    /// That position and since when, while the account has yet to state the
    /// position after an order that filled.
    awaiting: Option<(Num, i64)>,
}

impl Target {
    /// A target with none set.
    pub fn new(instrument: Instrument, settings: TargetSettings) -> Target {
        Target {
            instrument,
            settings,
            target: None,
            order: None,
            kept: Kept::default(),
            after: i64::MIN,
            sent_at: Num::ZERO,
            awaiting: None,
        }
    }

    /// Its settings, to change.
    pub fn settings_mut(&mut self) -> &mut TargetSettings {
        &mut self.settings
    }

    /// **Set the position wanted**, signed, or none: zero closes the
    /// position. Nothing is sent until it is next stepped.
    pub fn set(&mut self, target: Option<Num>) {
        self.target = target;
    }

    /// The position wanted.
    pub fn target(&self) -> Option<Num> {
        self.target
    }

    /// The order it sent, where that has not ended.
    pub fn order(&self) -> Option<&Tracked> {
        self.order.as_ref()
    }

    /// Its ended orders, kept for their late fills.
    pub fn ended(&self) -> &[Tracked] {
        self.kept.orders()
    }

    /// Whether `id` is its live order's.
    pub fn holds(&self, id: &str) -> bool {
        self.order.as_ref().is_some_and(|o| o.is(id))
    }

    fn settle(&mut self, now: i64) {
        let Some(end) = self.order.as_ref().and_then(Tracked::ended) else {
            return;
        };
        let order = self.order.take().expect("an ended order");
        if order.filled() > Num::ZERO {
            // The account states the new position in its own time: until it
            // does, the position held is the one the order was sized from.
            self.awaiting = Some((self.sent_at, now));
        } else {
            self.after = now + self.settings.wait_micros;
        }
        if end == End::Refused {
            self.after = now + self.settings.wait_micros;
        }
        if self.settings.rest_micros > 0 {
            self.after = self.after.max(now + self.settings.rest_micros);
        }
        self.kept.keep(order);
    }

    /// **Hand it an account event.** A fill or update of its order is
    /// counted, as are the late fills of its ended ones.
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

    /// **Hand it a refusal.** A refused order starts its wait.
    pub fn on_refused(&mut self, client_order_id: &str, now: i64) -> Option<Refusal> {
        let refusal = self.order.as_mut()?.on_refused(client_order_id, now)?;
        self.settle(now);
        Some(refusal)
    }

    /// **Send the next order toward the target**, where one is due.
    ///
    /// `position` is the account's, signed, as its newest position set
    /// states it. The order is immediate or cancelled: a limit at the touch
    /// it trades against, moved against the algo by the settings' worst
    /// distance and rounded outward to a valid price. It is no larger than
    /// the per-order limit in force allows, the rest following once it has
    /// ended; it is reduce-only where it moves the position toward zero, and
    /// a move through zero goes as two orders, the reducing one first.
    pub fn step(&mut self, ctx: &mut Ctx, position: Num, touch: Option<Touch>) -> Moved {
        let now = ctx.now_micros();
        self.kept.prune(&self.settings.orders, now);
        if let Some(order) = self.order.as_mut() {
            order.step(ctx, &self.settings.orders, touch);
        }
        self.settle(now);
        // The account has stated the position after the last fill, or has
        // had its time to.
        if self
            .awaiting
            .is_some_and(|(at_send, since)| !self.awaits(position, at_send, since, now))
            && self.order.is_none()
            && self.target.is_some()
            && now >= self.after
        {
            self.awaiting = None;
        }
        match self.next(ctx, position, touch) {
            Ok(order) => {
                self.sent_at = position;
                self.order = Some(Tracked::place(ctx, order));
                Moved::Sent
            }
            Err(moved) => moved,
        }
    }

    fn awaits(&self, position: Num, at_send: Num, since: i64, now: i64) -> bool {
        position == at_send && now - since < self.settings.orders.stuck_micros
    }

    /// **The order a step would send now**, or why it would send none.
    /// Nothing is sent and nothing changes: for an algo that does something
    /// first where an order is due, such as cancelling what rests. An order
    /// of its still in flight answers [`Moved::InFlight`], though a step may
    /// find it has ended.
    pub fn next(&self, ctx: &Ctx, position: Num, touch: Option<Touch>) -> Result<Order, Moved> {
        let now = ctx.now_micros();
        if self.order.is_some() {
            return Err(Moved::InFlight);
        }
        let Some(target) = self.target else {
            return Err(Moved::Idle);
        };
        if now < self.after {
            return Err(Moved::Waiting);
        }
        if self
            .awaiting
            .is_some_and(|(at_send, since)| self.awaits(position, at_send, since, now))
        {
            return Err(Moved::AwaitingPosition);
        }
        // Through zero: the reducing part first, to flat.
        let through = position * target < Num::ZERO;
        let toward = if through { Num::ZERO } else { target };
        let reduces = position != Num::ZERO && toward.abs() < position.abs();
        let difference = toward - position;
        let want = difference.abs();
        if want <= Num::ZERO || want < self.settings.band {
            return Err(Moved::AtTarget);
        }
        let side = if difference > Num::ZERO {
            Side::Bid
        } else {
            Side::Ask
        };
        let (venue, ticker) = (&self.instrument.venue, &self.instrument.ticker);
        let Some(terms) = ctx.terms(venue, ticker) else {
            return Err(Moved::NoTerms);
        };
        let close = touch.map(|t| t.opposite(side));
        let limit = if self.settings.market {
            None
        } else {
            let Some(close) = close else {
                return Err(Moved::NoTouch);
            };
            let worst = match side {
                Side::Bid => valid_price(terms, close * (Num::ONE + self.settings.worst), true),
                Side::Ask => valid_price(terms, close * (Num::ONE - self.settings.worst), false),
            };
            match worst {
                Some(price) => Some(price),
                None => return Err(Moved::NoOrder(NoOrder::NoPrice)),
            }
        };
        // The per-order limit holds reducing orders too: a close larger than
        // it goes out in parts.
        let mut size = want;
        let judged = limit.or(close);
        if let Some(limits) = ctx.limits_for(venue, ticker) {
            let Some(price) = judged.filter(|p| *p > Num::ZERO) else {
                return Err(Moved::NoTouch);
            };
            size = size.min(floor_size(terms, limits.order_usd / price));
        }
        let size = match order_size(terms, size, judged.unwrap_or(Num::ZERO)) {
            Ok(size) => size,
            // A market order with no touch has no worth to judge: its size
            // alone is checked.
            Err(NoOrder::BelowMinNotional) if judged.is_none() => floor_size(terms, size),
            Err(why) => return Err(Moved::NoOrder(why)),
        };
        // A limit is immediate or cancelled. A market order is immediate by
        // what it is, and is sent as the venue's own kind of one.
        let order = match (limit, side) {
            (Some(price), Side::Bid) => ioc(Order::limit_buy(venue, ticker, size, price)),
            (Some(price), Side::Ask) => ioc(Order::limit_sell(venue, ticker, size, price)),
            (None, Side::Bid) => Order::market_buy(venue, ticker, size),
            (None, Side::Ask) => Order::market_sell(venue, ticker, size),
        };
        Ok(if reduces { order.reduce_only() } else { order })
    }
}

fn ioc(mut order: Order) -> Order {
    order.time_in_force = TimeInForce::Ioc;
    order
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::{Intent, Limits, Pricing, RecordLimits};
    use crate::testing::{Rig, fill, instrument, n, placed, terms, update};
    use std::collections::BTreeMap;

    struct Bench {
        rig: Rig,
        target: Target,
        touch: Option<Touch>,
    }

    impl Bench {
        fn new() -> Bench {
            Bench::with(TargetSettings::default())
        }

        fn with(settings: TargetSettings) -> Bench {
            Bench {
                rig: Rig::new(),
                target: Target::new(instrument(), settings),
                touch: Some(Touch::new(n("100"), n("100.5"))),
            }
        }

        fn limited(order_usd: &str) -> Bench {
            let mut bench = Bench::new();
            bench.rig.limits = Some(RecordLimits {
                defaults: Limits {
                    order_usd: n(order_usd),
                    instrument_usd: n("1000000"),
                    gross_usd: n("1000000"),
                },
                classes: BTreeMap::new(),
            });
            bench
        }

        fn step(&mut self, position: &str) -> (Moved, Vec<Intent>) {
            let (target, touch) = (&mut self.target, self.touch);
            self.rig.run(|ctx| target.step(ctx, n(position), touch))
        }

        fn id(&self) -> String {
            self.target.order().expect("an order").id().to_string()
        }

        /// Its order fills `size` and ends.
        fn fills(&mut self, side: &str, size: &str, status: &str) {
            let id = self.id();
            self.target
                .on_account(&fill(&id, side, "99.5", size), self.rig.now);
            self.target.on_account(&update(&id, status), self.rig.now);
        }
    }

    /// The one order among `sent`: side, size, limit, reduce-only.
    fn the_order(sent: &[Intent]) -> (Side, Num, Option<Num>, bool) {
        let orders = placed(sent);
        assert_eq!(orders.len(), 1, "{sent:?}");
        let order = orders[0];
        assert_eq!(order.time_in_force, TimeInForce::Ioc);
        let limit = match order.pricing {
            Pricing::Limit(price) => Some(price),
            Pricing::Market => None,
        };
        (order.side, order.size, limit, order.reduce_only)
    }

    #[test]
    fn the_next_order_is_told_without_being_sent() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        let (target, touch) = (&bench.target, bench.touch);
        let (next, sent) = bench.rig.run(|ctx| target.next(ctx, n("3"), touch));
        let order = next.expect("an order is due");
        assert_eq!(
            (order.side, order.size, order.reduce_only),
            (Side::Ask, n("3"), true)
        );
        assert!(sent.is_empty());
        assert!(bench.target.order().is_none());
        // The step sends the same order; while it is out, none is next.
        let (_, sent) = bench.step("3");
        assert_eq!(placed(&sent), [&order]);
        let (target, touch) = (&bench.target, bench.touch);
        let (next, _) = bench.rig.run(|ctx| target.next(ctx, n("3"), touch));
        assert_eq!(next, Err(Moved::InFlight));
    }

    #[test]
    fn a_rest_after_each_order_spaces_the_parts_of_a_move() {
        let mut bench = Bench::with(TargetSettings {
            rest_micros: 30_000_000,
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3").0, Moved::Sent);
        // Filled in part and ended: the account states 2 left, and the next
        // part still waits out the rest.
        bench.fills("ask", "1", "cancelled");
        bench.rig.after(29);
        assert_eq!(bench.step("2").0, Moved::Waiting);
        bench.rig.after(1);
        let (moved, sent) = bench.step("2");
        assert_eq!(moved, Moved::Sent);
        assert_eq!(the_order(&sent).1, n("2"));
    }

    #[test]
    fn a_market_order_is_sent_as_one() {
        let mut bench = Bench::with(TargetSettings {
            market: true,
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("3");
        let orders = placed(&sent);
        assert_eq!(orders[0].pricing, Pricing::Market);
        assert_eq!(
            orders[0].time_in_force,
            Order::market_sell("hyperliquid", "X", n("3")).time_in_force
        );
    }

    #[test]
    fn closing_a_long() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        let (moved, sent) = bench.step("3");
        assert_eq!(moved, Moved::Sent);
        // An immediate sell of 3, reduce-only, at a worst price 2% through
        // the bid.
        assert_eq!(the_order(&sent), (Side::Ask, n("3"), Some(n("98")), true));
    }

    #[test]
    fn hedging_toward_a_target() {
        let mut bench = Bench::new();
        bench.target.set(Some(n("0.1")));
        let (_, sent) = bench.step("0.64");
        // The difference of 0.54, rounded down to the step of 0.1.
        assert_eq!(the_order(&sent), (Side::Ask, n("0.5"), Some(n("98")), true));
        // Buying toward a larger position is not reducing.
        let mut bench = Bench::new();
        bench.target.set(Some(n("1")));
        let (_, sent) = bench.step("0.4");
        assert_eq!(
            the_order(&sent),
            (Side::Bid, n("0.6"), Some(n("102.6")), false)
        );
    }

    #[test]
    fn within_the_band_or_under_the_minimum_nothing_is_sent() {
        let mut bench = Bench::with(TargetSettings {
            band: n("0.5"),
            ..TargetSettings::default()
        });
        bench.target.set(Some(n("1")));
        assert_eq!(bench.step("0.6"), (Moved::AtTarget, vec![]));
        assert_eq!(bench.step("1"), (Moved::AtTarget, vec![]));
        assert_eq!(bench.step("0.5").0, Moved::Sent);
        // Under the instrument's minimum size.
        let mut bench = Bench::new();
        bench.target.set(Some(n("1")));
        assert_eq!(
            bench.step("0.95"),
            (Moved::NoOrder(NoOrder::BelowMinSize), vec![])
        );
        // With no target set, nothing.
        bench.target.set(None);
        assert_eq!(bench.step("3"), (Moved::Idle, vec![]));
    }

    #[test]
    fn one_order_in_flight_at_a_time() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3").0, Moved::Sent);
        assert_eq!(bench.step("3"), (Moved::InFlight, vec![]));
        bench.rig.after(10);
        assert_eq!(bench.step("3"), (Moved::InFlight, vec![]));
    }

    #[test]
    fn after_a_refusal_it_waits() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        let id = bench.id();
        assert_eq!(
            bench.target.on_refused(&id, bench.rig.now),
            Some(Refusal::Order)
        );
        bench.rig.after(5);
        assert_eq!(bench.step("3"), (Moved::Waiting, vec![]));
        bench.rig.after(25);
        assert_eq!(bench.step("3").0, Moved::Sent);
    }

    #[test]
    fn the_rest_follows_once_the_first_has_ended() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        bench.fills("ask", "2", "cancelled");
        // The account has not yet stated the position after it.
        assert_eq!(bench.step("3"), (Moved::AwaitingPosition, vec![]));
        let (moved, sent) = bench.step("1");
        assert_eq!(moved, Moved::Sent);
        assert_eq!(the_order(&sent), (Side::Ask, n("1"), Some(n("98")), true));
    }

    #[test]
    fn an_order_that_filled_nothing_is_not_sent_again_at_once() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        let id = bench.id();
        bench
            .target
            .on_account(&update(&id, "cancelled"), bench.rig.now);
        assert_eq!(bench.step("3"), (Moved::Waiting, vec![]));
        bench.rig.after(30);
        assert_eq!(bench.step("3").0, Moved::Sent);
    }

    #[test]
    fn a_sell_at_a_worst_price() {
        let mut bench = Bench::with(TargetSettings {
            worst: n("0.01"),
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("3");
        // A bid of 100, 1% through, on a tick of 0.1.
        assert_eq!(the_order(&sent).2, Some(n("99")));
        // A buy is priced through the ask, rounded up.
        let mut bench = Bench::with(TargetSettings {
            worst: n("0.01"),
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("-3");
        assert_eq!(
            the_order(&sent),
            (Side::Bid, n("3"), Some(n("101.6")), true)
        );
    }

    #[test]
    fn with_no_valid_price_nothing_is_sent_and_the_algo_is_told_why() {
        let mut bench = Bench::new();
        bench.rig = Rig::with(terms("0", "0.1", "0.1"));
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3"), (Moved::NoOrder(NoOrder::NoPrice), vec![]));
        // With no touch, there is nothing to price against.
        let mut bench = Bench::new();
        bench.touch = None;
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3"), (Moved::NoTouch, vec![]));
    }

    #[test]
    fn a_market_order_where_the_algo_asks_for_one() {
        let mut bench = Bench::with(TargetSettings {
            market: true,
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("3");
        assert_eq!(the_order(&sent), (Side::Ask, n("3"), None, true));
    }

    #[test]
    fn a_close_larger_than_one_order_may_be_goes_in_parts() {
        // 392 dollars an order, at a worst price of 98: 4 at a time.
        let mut bench = Bench::limited("392");
        bench.target.set(Some(Num::ZERO));
        let mut sizes = Vec::new();
        for position in ["10", "6", "2"] {
            let (moved, sent) = bench.step(position);
            assert_eq!(moved, Moved::Sent);
            let (side, size, _, reduce_only) = the_order(&sent);
            assert_eq!((side, reduce_only), (Side::Ask, true));
            // No second order while the first has not ended.
            assert_eq!(bench.step(position).0, Moved::InFlight);
            bench.fills("ask", &size.to_string(), "filled");
            sizes.push(size);
        }
        assert_eq!(sizes, [n("4"), n("4"), n("2")]);
        assert_eq!(bench.step("0"), (Moved::AtTarget, vec![]));
    }

    #[test]
    fn a_move_through_zero_goes_as_two_orders() {
        let mut bench = Bench::new();
        bench.target.set(Some(n("-1")));
        let (_, sent) = bench.step("2");
        assert_eq!(the_order(&sent), (Side::Ask, n("2"), Some(n("98")), true));
        bench.fills("ask", "2", "filled");
        let (_, sent) = bench.step("0");
        assert_eq!(the_order(&sent), (Side::Ask, n("1"), Some(n("98")), false));
    }

    #[test]
    fn the_position_is_the_accounts_and_never_a_sum_of_fills() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        // The order filled; its fill never reached the algo, only its end.
        let id = bench.id();
        bench
            .target
            .on_account(&update(&id, "filled"), bench.rig.now);
        bench.rig.after(30);
        // The account's next position set states it flat: nothing further.
        assert_eq!(bench.step("0"), (Moved::AtTarget, vec![]));
    }

    #[test]
    fn an_immediate_order_unheard_of_ends_and_the_rest_is_sent() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        let id = bench.id();
        // A real account: a fill of 1 named by the venue's id, and no end.
        bench
            .target
            .on_account(&crate::testing::named(&id, "55", "open"), bench.rig.now);
        bench
            .target
            .on_account(&fill("55", "ask", "99.5", "1"), bench.rig.now);
        bench.rig.after(29);
        assert_eq!(bench.step("2").0, Moved::InFlight);
        bench.rig.after(1);
        let (moved, sent) = bench.step("2");
        assert_eq!(moved, Moved::Sent);
        assert_eq!(the_order(&sent).1, n("2"));
        // A fill for the ended one, later, is counted on it.
        assert_eq!(
            bench
                .target
                .on_account(&fill("55", "ask", "99.5", "0.5"), bench.rig.now),
            Heard::LateFill
        );
        assert_eq!(bench.target.ended()[0].filled(), n("1.5"));
    }

    #[test]
    fn a_position_is_read_from_the_position_set() {
        let rows = |size: &str| {
            let position: galata_wire::Position = serde_json::from_value(serde_json::json!({
                "instrument_venue": "hyperliquid", "ticker": "X", "size": size,
                "entry_price": "100",
            }))
            .unwrap();
            vec![Event::Position(position)]
        };
        let mut book = Book::default();
        book.sets.insert(Kind::Positions, rows("-2.5"));
        let held = Held::in_book(&book, &instrument());
        assert_eq!((held.size, held.entry), (n("-2.5"), Some(n("100"))));
        // An instrument with no row is flat.
        let other = Instrument::new("hyperliquid", "Y");
        assert_eq!(Held::in_book(&book, &other), Held::default());
        // An event that is no position set states nothing.
        assert_eq!(Held::in_set(&update("a", "open"), &instrument()), None);
    }
}
