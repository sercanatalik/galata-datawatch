//! **One order followed from sent to ended** (`add-algo-order-tracking`):
//! what the venue has acknowledged, what has filled, how it ended, and
//! whether it is stuck.
//!
//! A [`Tracked`] order is plain state. The algo feeds it what its callbacks
//! are handed ([`Tracked::on_account`], [`Tracked::on_refused`]) and steps it
//! ([`Tracked::step`]); it sends a cancel only inside that step, and reads
//! the time only from the [`Ctx`] it is handed. The same calls at the same
//! times send the same cancels.
//!
//! **How an order's end is told differs by account, and is decided here.**
//! Paper sends an order update. A real account tells an immediate-or-cancel
//! order that never rested by its fills alone, and one filled in part may
//! never be told as ended. So a resting order ends only by an update, and an
//! immediate one by an update, by fills reaching its size, or by the stuck
//! time passing with no word of it. The algo states no account kind.

use galata_wire::{Envelope, Event, Num, Side};

use crate::algo::{Ctx, Instrument, Order, Pricing, TimeInForce};
use crate::sizing::Touch;

/// **How long before an order is stuck**, and what is done about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    /// How long an order may go unacknowledged, a cancel unconfirmed, a
    /// resting order crossed and not filled, or an immediate order unheard
    /// of. 30 seconds by default.
    pub stuck_micros: i64,
    /// How many cancels are sent for one order before it is given up. 3 by
    /// default.
    pub cancel_tries: u32,
    /// How long an ended order is kept, for a fill that arrives after its
    /// end. 10 minutes by default.
    pub keep_ended_micros: i64,
    /// Whether an immediate order's stuck time runs from when it was sent,
    /// whatever was heard of it since, and not from the last word of it. No
    /// by default: a fill in part starts the time again.
    pub immediate_from_send: bool,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            stuck_micros: 30_000_000,
            cancel_tries: 3,
            keep_ended_micros: 600_000_000,
            immediate_from_send: false,
        }
    }
}

/// How an order ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// Filled whole.
    Filled,
    /// Cancelled, by the algo or by the venue.
    Cancelled,
    /// Refused: it was never an order.
    Refused,
    /// An immediate order of which nothing more was heard for the stuck
    /// time.
    Unanswered,
    /// Its cancels were never confirmed: the algo cancels all its orders and
    /// starts over.
    GaveUp,
    /// Its cancel was refused: what became of it is the venue's to say.
    Unknown,
    /// Ended by the venue under another status.
    Venue,
}

/// Where an order stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Sent, and not yet acknowledged.
    Sent,
    /// Acknowledged, and live.
    Open,
    /// A cancel has been sent and is not confirmed.
    Cancelling,
    /// Ended.
    Ended(End),
}

/// Why a stuck order was cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stuck {
    /// The venue never acknowledged it.
    Unacknowledged,
    /// The opposite touch reached its price and it did not fill.
    Crossed,
}

/// **The algo's own check of one order it tracks**, as its runner reports it
/// (`algo-runner`, "The runner reports its tracked orders' checks"): the
/// order's client id, where it stands and since when. Never its size or
/// price.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Check {
    /// The order's client id, as the algo placed it.
    pub client_order_id: String,
    /// `resting` (acknowledged and resting), `not_acknowledged`,
    /// `cancel_unconfirmed` (a cancel sent and not confirmed) or
    /// `crossed_not_filled` (the opposite touch reached its price and it did
    /// not fill).
    pub check: &'static str,
    /// When that check began.
    pub since_micros: i64,
}

/// What a step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stepped {
    /// Nothing.
    Nothing,
    /// A stuck order was cancelled: a stuck cancel, for the algo to count.
    StuckCancel(Stuck),
    /// An unconfirmed cancel was sent again.
    CancelResent,
    /// An immediate order ended, nothing more having been heard of it.
    Ended,
    /// Given up: the algo cancels all its orders and starts over.
    GaveUp,
}

/// What an account event was to an order, or to a part holding orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Heard {
    /// Nothing of its.
    NotMine,
    /// A fill, counted on a live order.
    Fill,
    /// A fill counted on an order that had already ended: the ended order
    /// changed.
    LateFill,
    /// An update that left it live.
    Update,
    /// It ended.
    Ended(End),
}

impl Heard {
    /// Whether the event was one of its orders'.
    pub fn is_mine(self) -> bool {
        self != Heard::NotMine
    }

    /// This, or `other` where this was nothing: for an algo that hands one
    /// event to several parts.
    pub fn or(self, other: Heard) -> Heard {
        if self.is_mine() { self } else { other }
    }

    /// **The fill nobody matched**: where `envelope` is a fill and no part
    /// took it, the fill, for the algo to report. No fill is dropped
    /// silently.
    pub fn unmatched(self, envelope: &Envelope) -> Option<Unmatched> {
        match &envelope.event {
            Event::Fill(f) if !self.is_mine() => Some(Unmatched {
                venue: f.instrument_venue.clone(),
                ticker: f.market.clone(),
                side: f.side,
                size: f.size,
                price: f.price,
                order_id: f.order_id.clone(),
            }),
            _ => None,
        }
    }
}

/// A fill that matched no order held.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unmatched {
    /// The instrument's venue, where the fill states one.
    pub venue: Option<String>,
    /// The instrument.
    pub ticker: String,
    /// Bought or sold.
    pub side: Side,
    /// How much.
    pub size: Num,
    /// At what price.
    pub price: Num,
    /// The order it names.
    pub order_id: String,
}

/// What a refusal was of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The order itself: it ended, refused.
    Order,
    /// Its cancel: it may still rest, and the venue's own update decides.
    Cancel,
    /// An amendment: the order rests as it was.
    Amend,
}

/// Whether a row names this instrument: by its stated venue where the row
/// states one, by ticker alone where it does not.
pub fn names(instrument: &Instrument, venue: Option<&str>, ticker: &str) -> bool {
    instrument.ticker == ticker && venue.is_none_or(|v| v == instrument.venue)
}

/// **One order, followed.**
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tracked {
    id: String,
    venue_id: Option<String>,
    instrument: Instrument,
    side: Side,
    price: Option<Num>,
    size: Num,
    immediate: bool,
    reduce_only: bool,
    filled: Num,
    cost: Num,
    state: State,
    acknowledged: bool,
    cancels: u32,
    /// When it was sent, or its last cancel was.
    since: i64,
    /// When anything was last heard of it.
    heard: i64,
    crossed_since: Option<i64>,
    amending: Option<Num>,
    ended_micros: Option<i64>,
}

impl Tracked {
    /// **Place `order` and follow it.**
    pub fn place(ctx: &mut Ctx, order: Order) -> Tracked {
        let now = ctx.now_micros();
        let mut tracked = Tracked {
            id: String::new(),
            venue_id: None,
            instrument: order.instrument.clone(),
            side: order.side,
            price: match order.pricing {
                Pricing::Limit(price) => Some(price),
                Pricing::Market => None,
            },
            size: order.size,
            immediate: order.time_in_force == TimeInForce::Ioc || order.pricing == Pricing::Market,
            reduce_only: order.reduce_only,
            filled: Num::ZERO,
            cost: Num::ZERO,
            state: State::Sent,
            acknowledged: false,
            cancels: 0,
            since: now,
            heard: now,
            crossed_since: None,
            amending: None,
            ended_micros: None,
        };
        tracked.id = ctx.place(order);
        tracked
    }

    /// **Follow an open order found at a start**, in the book the runner
    /// hands [`Algo::on_start`](crate::Algo::on_start): open and
    /// acknowledged, with what had already filled counted at its price.
    /// `None` for an order with no client id, price or size: not one an algo
    /// placed.
    pub fn adopt(found: &galata_wire::Order, instrument: Instrument, now: i64) -> Option<Tracked> {
        let id = found.client_id.clone()?;
        let price = found.limit_price?;
        let size = found.size?;
        let filled = (size - found.remaining.unwrap_or(size)).max(Num::ZERO);
        Some(Tracked {
            id,
            venue_id: Some(found.order_id.clone()),
            instrument,
            side: found.side,
            price: Some(price),
            size,
            immediate: false,
            reduce_only: found.reduce_only.unwrap_or(false),
            filled,
            cost: filled * price,
            state: State::Open,
            acknowledged: true,
            cancels: 0,
            since: now,
            heard: now,
            crossed_since: None,
            amending: None,
            ended_micros: None,
        })
    }

    /// Its client id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The venue's id, once an update has stated it.
    pub fn venue_id(&self) -> Option<&str> {
        self.venue_id.as_deref()
    }

    /// Its instrument.
    pub fn instrument(&self) -> &Instrument {
        &self.instrument
    }

    /// Buy or sell.
    pub fn side(&self) -> Side {
        self.side
    }

    /// Its limit, as the venue last stated it or as it was sent; none for a
    /// market order.
    pub fn price(&self) -> Option<Num> {
        self.price
    }

    /// Its size.
    pub fn size(&self) -> Num {
        self.size
    }

    /// Whether it only reduces a position.
    pub fn reduce_only(&self) -> bool {
        self.reduce_only
    }

    /// What has filled.
    pub fn filled(&self) -> Num {
        self.filled
    }

    /// What the filled part cost: the sum of size times price.
    pub fn cost(&self) -> Num {
        self.cost
    }

    /// The average price of what filled, where anything has.
    pub fn average(&self) -> Option<Num> {
        (self.filled > Num::ZERO).then(|| self.cost / self.filled)
    }

    /// Where it stands.
    pub fn state(&self) -> State {
        self.state
    }

    /// How it ended, once it has.
    pub fn ended(&self) -> Option<End> {
        match self.state {
            State::Ended(end) => Some(end),
            _ => None,
        }
    }

    /// Whether it has not ended.
    pub fn is_live(&self) -> bool {
        self.ended().is_none()
    }

    /// Whether the venue has stated it, by an update, a fill or a start's
    /// book.
    pub fn acknowledged(&self) -> bool {
        self.acknowledged
    }

    /// How many cancels have been sent for it.
    pub fn cancels(&self) -> u32 {
        self.cancels
    }

    /// When it ended.
    pub fn ended_micros(&self) -> Option<i64> {
        self.ended_micros
    }

    /// When it was sent, or last sent a cancel.
    pub fn since_micros(&self) -> i64 {
        self.since
    }

    /// The price of an amendment sent and not yet stated by the venue.
    pub fn amending(&self) -> Option<Num> {
        self.amending
    }

    /// Whether `id` is its client id or its venue id.
    pub fn is(&self, id: &str) -> bool {
        self.id == id || self.venue_id.as_deref() == Some(id)
    }

    fn end(&mut self, end: End, now: i64) {
        self.state = State::Ended(end);
        self.ended_micros = Some(now);
        self.amending = None;
    }

    /// **Hand it an account event.** A fill or an order update of its own is
    /// counted, matched by its client id or, once stated, its venue id; any
    /// other event is not its.
    pub fn on_account(&mut self, envelope: &Envelope, now: i64) -> Heard {
        match &envelope.event {
            Event::Fill(f) => {
                if !names(&self.instrument, f.instrument_venue.as_deref(), &f.market)
                    || !self.is(&f.order_id)
                {
                    return Heard::NotMine;
                }
                self.filled += f.size;
                self.cost += f.size * f.price;
                self.heard = now;
                if !self.is_live() {
                    return Heard::LateFill;
                }
                self.acknowledged = true;
                if self.state == State::Sent {
                    self.state = State::Open;
                }
                // An immediate order that never rested is told, on a real
                // account, by its fills alone.
                if self.immediate && self.filled >= self.size {
                    self.end(End::Filled, now);
                    return Heard::Ended(End::Filled);
                }
                Heard::Fill
            }
            Event::OrderUpdate(o) => {
                let id = o.client_id.as_deref().unwrap_or(&o.order_id);
                if !self.is(id) && !self.is(&o.order_id) {
                    return Heard::NotMine;
                }
                self.venue_id = Some(o.order_id.clone());
                self.heard = now;
                let end = match o.status.as_deref() {
                    Some("open") => None,
                    Some("filled") => Some(End::Filled),
                    Some(s) if s.contains("cancel") => Some(End::Cancelled),
                    Some("rejected") => Some(End::Refused),
                    _ => Some(End::Venue),
                };
                match (self.ended(), end) {
                    (None, None) => {
                        self.acknowledged = true;
                        if self.state == State::Sent {
                            self.state = State::Open;
                        }
                        // Its price is read from an update only while an
                        // amendment is out: the price is otherwise the one
                        // it was placed at. Its size is never read from one:
                        // a real account's update states what remains as
                        // the size.
                        if self.amending.is_some()
                            && let Some(price) = o.limit_price
                        {
                            self.price = Some(price);
                            if self.amending == Some(price) {
                                self.amending = None;
                            }
                        }
                        Heard::Update
                    }
                    (None, Some(end)) => {
                        self.end(end, now);
                        Heard::Ended(end)
                    }
                    // Already ended: the venue's own word replaces a guess.
                    (Some(End::Unanswered | End::Unknown | End::GaveUp), Some(end)) => {
                        self.state = State::Ended(end);
                        Heard::Update
                    }
                    (Some(_), _) => Heard::Update,
                }
            }
            _ => Heard::NotMine,
        }
    }

    /// **Hand it a refusal** the runner handed the algo. `None` where the id
    /// is not its, or it had already ended.
    pub fn on_refused(&mut self, client_order_id: &str, now: i64) -> Option<Refusal> {
        if self.id != client_order_id || !self.is_live() {
            return None;
        }
        self.heard = now;
        if self.state == State::Cancelling {
            self.end(End::Unknown, now);
            return Some(Refusal::Cancel);
        }
        if self.amending.take().is_some() && self.acknowledged {
            return Some(Refusal::Amend);
        }
        self.end(End::Refused, now);
        Some(Refusal::Order)
    }

    /// **Where it stands, as its runner reports it**: `None` once it has
    /// ended, which leaves the report.
    pub fn check(&self) -> Option<Check> {
        let (check, since_micros) = match self.state {
            State::Ended(_) => return None,
            State::Sent => ("not_acknowledged", self.since),
            State::Cancelling => ("cancel_unconfirmed", self.since),
            State::Open => match self.crossed_since {
                Some(at) => ("crossed_not_filled", at),
                None => ("resting", self.since),
            },
        };
        Some(Check {
            client_order_id: self.id.clone(),
            check,
            since_micros,
        })
    }

    /// **Send a cancel for it.** Nothing where it has ended or a cancel is
    /// already out; whether one was sent.
    pub fn cancel(&mut self, ctx: &mut Ctx) -> bool {
        if !matches!(self.state, State::Sent | State::Open) {
            return false;
        }
        self.send_cancel(ctx);
        true
    }

    fn send_cancel(&mut self, ctx: &mut Ctx) {
        self.state = State::Cancelling;
        self.cancels += 1;
        self.since = ctx.now_micros();
        ctx.cancel(&self.id);
    }

    /// **Ask for its price to change.** It reads as at the new price only
    /// once an order update states it. Nothing where it is not open.
    pub fn amend(&mut self, ctx: &mut Ctx, price: Num) -> bool {
        if self.state != State::Open {
            return false;
        }
        self.amending = Some(price);
        ctx.amend(&self.id, Some(price), None);
        true
    }

    /// **Check whether it is stuck, and act**: cancel an order never
    /// acknowledged or crossed and not filled, send an unconfirmed cancel
    /// again, give up after the settings' number of cancels, and end an
    /// immediate order nothing more was heard of.
    ///
    /// `touch` is the instrument's, where the algo holds one: the time
    /// crossed starts again whenever the touch moves back, or is not known.
    pub fn step(&mut self, ctx: &mut Ctx, settings: &Settings, touch: Option<Touch>) -> Stepped {
        let now = ctx.now_micros();
        if !self.is_live() {
            return Stepped::Nothing;
        }
        if self.immediate {
            let since = if settings.immediate_from_send {
                self.since
            } else {
                self.heard
            };
            if now - since >= settings.stuck_micros {
                self.end(End::Unanswered, now);
                return Stepped::Ended;
            }
            return Stepped::Nothing;
        }
        let crossed = match (touch, self.price) {
            (Some(touch), Some(price)) => match self.side {
                Side::Bid => touch.ask <= price,
                Side::Ask => touch.bid >= price,
            },
            _ => false,
        };
        self.crossed_since = if crossed {
            self.crossed_since.or(Some(now))
        } else {
            None
        };
        if self.state == State::Open
            && self
                .crossed_since
                .is_some_and(|at| now - at >= settings.stuck_micros)
        {
            self.send_cancel(ctx);
            return Stepped::StuckCancel(Stuck::Crossed);
        }
        if now - self.since < settings.stuck_micros {
            return Stepped::Nothing;
        }
        match self.state {
            State::Sent => {
                self.send_cancel(ctx);
                Stepped::StuckCancel(Stuck::Unacknowledged)
            }
            State::Cancelling if self.cancels < settings.cancel_tries => {
                self.send_cancel(ctx);
                Stepped::CancelResent
            }
            State::Cancelling => {
                self.end(End::GaveUp, now);
                Stepped::GaveUp
            }
            State::Open | State::Ended(_) => Stepped::Nothing,
        }
    }
}

/// **Ended orders, kept for the fills that arrive after their end.**
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Kept {
    orders: Vec<Tracked>,
}

impl Kept {
    /// Keep an ended order.
    pub fn keep(&mut self, order: Tracked) {
        self.orders.push(order);
    }

    /// The orders kept, oldest first.
    pub fn orders(&self) -> &[Tracked] {
        &self.orders
    }

    /// Hand them an account event: a fill for one of them is counted on it.
    pub fn on_account(&mut self, envelope: &Envelope, now: i64) -> Heard {
        self.orders
            .iter_mut()
            .map(|order| order.on_account(envelope, now))
            .find(|heard| heard.is_mine())
            .unwrap_or(Heard::NotMine)
    }

    /// Forget each order that ended longer ago than the settings keep one.
    pub fn prune(&mut self, settings: &Settings, now: i64) {
        self.orders.retain(|order| {
            order
                .ended_micros
                .is_none_or(|at| now - at < settings.keep_ended_micros)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Rig, cancelled, fill, instrument, n, named, resting, update};

    fn buy(rig: &mut Rig, size: &str, price: &str) -> Tracked {
        rig.run(|ctx| Tracked::place(ctx, Order::limit_buy("hyperliquid", "X", n(size), n(price))))
            .0
    }

    fn ioc(rig: &mut Rig, size: &str) -> Tracked {
        rig.run(|ctx| {
            let mut order = Order::limit_sell("hyperliquid", "X", n(size), n("99"));
            order.time_in_force = TimeInForce::Ioc;
            Tracked::place(ctx, order)
        })
        .0
    }

    fn step(rig: &mut Rig, order: &mut Tracked, touch: Option<(&str, &str)>) -> (Stepped, usize) {
        let touch = touch.map(|(bid, ask)| Touch::new(n(bid), n(ask)));
        let (stepped, sent) = rig.run(|ctx| order.step(ctx, &Settings::default(), touch));
        (stepped, cancelled(&sent).len())
    }

    #[test]
    fn its_check_follows_it_and_leaves_once_it_ends() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let sent_at = rig.now;
        let id = order.id().to_string();
        assert_eq!(
            order.check(),
            Some(Check {
                client_order_id: id.clone(),
                check: "not_acknowledged",
                since_micros: sent_at,
            })
        );
        order.on_account(&update(&id, "open"), rig.now);
        assert_eq!(order.check().unwrap().check, "resting");
        // A cancel sent and not confirmed: stuck, since the cancel.
        rig.now += 40_000_000;
        let cancel_at = rig.now;
        rig.run(|ctx| order.cancel(ctx));
        let stuck = order.check().unwrap();
        assert_eq!(
            (stuck.check, stuck.since_micros),
            ("cancel_unconfirmed", cancel_at)
        );
        // Ended: it leaves the report.
        order.on_account(&update(&id, "cancelled"), rig.now);
        assert_eq!(order.check(), None);
    }

    #[test]
    fn acknowledged_then_filled_in_part() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        assert_eq!(order.state(), State::Sent);
        let id = order.id().to_string();
        assert_eq!(
            order.on_account(&update(&id, "open"), rig.now),
            Heard::Update
        );
        assert_eq!(
            order.on_account(&fill(&id, "bid", "100", "1"), rig.now),
            Heard::Fill
        );
        assert_eq!(order.state(), State::Open);
        assert_eq!((order.filled(), order.cost()), (n("1"), n("100")));
        assert_eq!(order.average(), Some(n("100")));
    }

    #[test]
    fn matched_by_the_venues_id() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        // Before the venue's id is stated, a fill naming it is not its.
        assert_eq!(
            order.on_account(&fill("777", "bid", "100", "1"), rig.now),
            Heard::NotMine
        );
        order.on_account(&named(&id, "777", "open"), rig.now);
        assert_eq!(order.venue_id(), Some("777"));
        assert_eq!(
            order.on_account(&fill("777", "bid", "100", "1"), rig.now),
            Heard::Fill
        );
        assert_eq!(order.filled(), n("1"));
        // Another order's events are not its.
        assert_eq!(
            order.on_account(&fill("778", "bid", "100", "1"), rig.now),
            Heard::NotMine
        );
        assert_eq!(
            order.on_account(&update("other", "filled"), rig.now),
            Heard::NotMine
        );
    }

    #[test]
    fn an_order_found_at_a_start() {
        let found = resting("a1-x-7", "bid", "100", "5", "3");
        let order = Tracked::adopt(&found, instrument(), 5).unwrap();
        assert_eq!(order.state(), State::Open);
        assert!(order.acknowledged());
        assert_eq!((order.filled(), order.cost()), (n("2"), n("200")));
        assert_eq!((order.id(), order.venue_id()), ("a1-x-7", Some("v-a1-x-7")));
        // An order nobody's algo placed is not adopted.
        let mut foreign = found.clone();
        foreign.client_id = None;
        assert_eq!(Tracked::adopt(&foreign, instrument(), 5), None);
    }

    /// Each event as paper tells it and as a real account does: the venue's
    /// id the client's own, or another.
    fn both_accounts(check: impl Fn(&dyn Fn(&str) -> String)) {
        check(&|id: &str| id.to_string());
        check(&|_: &str| "9001".to_string());
    }

    #[test]
    fn an_immediate_order_is_told_by_its_fills_alone() {
        both_accounts(|venue_id| {
            let mut rig = Rig::new();
            let mut order = ioc(&mut rig, "2");
            let id = order.id().to_string();
            let venue = venue_id(&id);
            if venue != id {
                // A real account's runner states the venue's id, and no end.
                order.on_account(&named(&id, &venue, "open"), rig.now);
            }
            assert_eq!(
                order.on_account(&fill(&venue, "ask", "99.5", "1.5"), rig.now),
                Heard::Fill
            );
            assert!(order.is_live());
            assert_eq!(
                order.on_account(&fill(&venue, "ask", "99", "0.5"), rig.now),
                Heard::Ended(End::Filled)
            );
            assert_eq!(order.ended(), Some(End::Filled));
            assert_eq!(order.filled(), n("2"));
        });
    }

    #[test]
    fn an_immediate_order_never_told_as_ended_ends_at_the_stuck_time() {
        both_accounts(|venue_id| {
            let mut rig = Rig::new();
            let mut order = ioc(&mut rig, "2");
            let id = order.id().to_string();
            let venue = venue_id(&id);
            if venue != id {
                order.on_account(&named(&id, &venue, "open"), rig.now);
            }
            order.on_account(&fill(&venue, "ask", "99", "1"), rig.now);
            rig.after(29);
            assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
            rig.after(1);
            // Ended, and no cancel sent for an order that does not rest.
            assert_eq!(step(&mut rig, &mut order, None), (Stepped::Ended, 0));
            assert_eq!(order.ended(), Some(End::Unanswered));
            assert_eq!(order.filled(), n("1"));
        });
    }

    #[test]
    fn an_immediate_orders_time_may_run_from_when_it_was_sent() {
        let settings = Settings {
            immediate_from_send: true,
            ..Settings::default()
        };
        let mut rig = Rig::new();
        let mut order = ioc(&mut rig, "2");
        let id = order.id().to_string();
        // A fill in part 20 s on does not start the time again.
        rig.after(20);
        order.on_account(&fill(&id, "ask", "99", "1"), rig.now);
        rig.after(9);
        let (stepped, _) = rig.run(|ctx| order.step(ctx, &settings, None));
        assert_eq!(stepped, Stepped::Nothing);
        rig.after(1);
        let (stepped, _) = rig.run(|ctx| order.step(ctx, &settings, None));
        assert_eq!(stepped, Stepped::Ended);
        assert_eq!(order.filled(), n("1"));
    }

    #[test]
    fn an_update_stating_what_remains_does_not_change_the_order() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "2", "100");
        let id = order.id().to_string();
        // A real account's update states what remains as the size, and may
        // state another price: with no amendment out, neither is read.
        let mut stated = update(&id, "open");
        if let Event::OrderUpdate(o) = &mut stated.event {
            o.size = Some(n("1.5"));
            o.remaining = Some(n("1.5"));
            o.limit_price = Some(n("99"));
        }
        assert_eq!(order.on_account(&stated, rig.now), Heard::Update);
        assert_eq!(order.size(), n("2"));
        assert_eq!(order.price(), Some(n("100")));
    }

    #[test]
    fn an_immediate_order_ends_by_its_update() {
        let mut rig = Rig::new();
        let mut order = ioc(&mut rig, "2");
        let id = order.id().to_string();
        order.on_account(&fill(&id, "ask", "99", "1"), rig.now);
        assert_eq!(
            order.on_account(&update(&id, "cancelled"), rig.now),
            Heard::Ended(End::Cancelled)
        );
        assert_eq!(order.filled(), n("1"));
    }

    #[test]
    fn a_resting_order_waits_for_its_update() {
        both_accounts(|venue_id| {
            let mut rig = Rig::new();
            let mut order = buy(&mut rig, "2", "100");
            let id = order.id().to_string();
            let venue = venue_id(&id);
            order.on_account(&named(&id, &venue, "open"), rig.now);
            assert_eq!(
                order.on_account(&fill(&venue, "bid", "100", "2"), rig.now),
                Heard::Fill
            );
            assert_eq!(order.state(), State::Open);
            assert_eq!(
                order.on_account(&named(&id, &venue, "filled"), rig.now),
                Heard::Ended(End::Filled)
            );
        });
    }

    #[test]
    fn an_order_never_acknowledged_is_cancelled() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        rig.after(29);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
        rig.after(2);
        assert_eq!(
            step(&mut rig, &mut order, None),
            (Stepped::StuckCancel(Stuck::Unacknowledged), 1)
        );
        assert_eq!(order.state(), State::Cancelling);
    }

    #[test]
    fn an_order_acknowledged_in_time_is_left() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        rig.after(2);
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        rig.after(29);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
        assert_eq!(order.state(), State::Open);
    }

    #[test]
    fn an_unconfirmed_cancel_is_sent_again_then_given_up() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        let (sent, _) = rig.run(|ctx| order.cancel(ctx));
        assert!(sent);
        // A second and a third, each 31 seconds after the one before.
        for cancels in [2, 3] {
            rig.after(31);
            assert_eq!(step(&mut rig, &mut order, None), (Stepped::CancelResent, 1));
            assert_eq!(order.cancels(), cancels);
        }
        // The third unconfirmed: given up, and no fourth.
        rig.after(31);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::GaveUp, 0));
        assert_eq!(order.ended(), Some(End::GaveUp));
        assert_eq!(order.cancels(), 3);
        // The venue's word, when it comes, replaces the guess.
        order.on_account(&update(&id, "cancelled"), rig.now);
        assert_eq!(order.ended(), Some(End::Cancelled));
    }

    #[test]
    fn a_cancel_confirmed_is_not_sent_again() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        rig.run(|ctx| order.cancel(ctx));
        // A second cancel is not sent while one is out.
        assert!(!rig.run(|ctx| order.cancel(ctx)).0);
        assert_eq!(
            order.on_account(&update(&id, "cancelled"), rig.now),
            Heard::Ended(End::Cancelled)
        );
        rig.after(31);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
    }

    #[test]
    fn an_order_crossed_for_the_stuck_time_is_cancelled() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        assert_eq!(
            step(&mut rig, &mut order, Some(("99.9", "100"))),
            (Stepped::Nothing, 0)
        );
        rig.after(31);
        assert_eq!(
            step(&mut rig, &mut order, Some(("99.8", "99.9"))),
            (Stepped::StuckCancel(Stuck::Crossed), 1)
        );
    }

    #[test]
    fn an_order_crossed_briefly_is_left() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        step(&mut rig, &mut order, Some(("99.9", "100")));
        rig.after(5);
        // The ask moves back above: the time crossed starts again.
        step(&mut rig, &mut order, Some(("100", "100.1")));
        rig.after(40);
        assert_eq!(
            step(&mut rig, &mut order, Some(("100", "100.1"))),
            (Stepped::Nothing, 0)
        );
        // Crossed again now: counted from now, not from before.
        assert_eq!(
            step(&mut rig, &mut order, Some(("99.9", "100"))),
            (Stepped::Nothing, 0)
        );
    }

    #[test]
    fn a_sell_is_crossed_by_the_bid() {
        let mut rig = Rig::new();
        let (mut order, _) = rig.run(|ctx| {
            Tracked::place(ctx, Order::limit_sell("hyperliquid", "X", n("1"), n("100")))
        });
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        step(&mut rig, &mut order, Some(("100", "100.1")));
        rig.after(30);
        assert_eq!(
            step(&mut rig, &mut order, Some(("100.2", "100.3"))),
            (Stepped::StuckCancel(Stuck::Crossed), 1)
        );
    }

    #[test]
    fn a_late_fill_is_counted_on_the_ended_order() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        order.on_account(&fill(&id, "bid", "100", "1"), rig.now);
        rig.run(|ctx| order.cancel(ctx));
        order.on_account(&update(&id, "cancelled"), rig.now);
        let mut kept = Kept::default();
        kept.keep(order);
        rig.after(2);
        assert_eq!(
            kept.on_account(&fill(&id, "bid", "100", "1"), rig.now),
            Heard::LateFill
        );
        assert_eq!(kept.orders()[0].filled(), n("2"));
        assert_eq!(kept.orders()[0].ended(), Some(End::Cancelled));
        // Kept for the settings' time, then forgotten.
        let settings = Settings::default();
        rig.after(590);
        kept.prune(&settings, rig.now);
        assert_eq!(kept.orders().len(), 1);
        rig.after(10);
        kept.prune(&settings, rig.now);
        assert!(kept.orders().is_empty());
    }

    #[test]
    fn a_fill_for_an_order_never_held_is_reported() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let stray = fill("nobody", "ask", "101.5", "0.7");
        let heard = order.on_account(&stray, rig.now);
        let unmatched = heard.unmatched(&stray).expect("no fill is dropped");
        assert_eq!(
            (
                unmatched.venue.as_deref(),
                unmatched.ticker.as_str(),
                unmatched.side,
                unmatched.size,
                unmatched.price
            ),
            (Some("hyperliquid"), "X", Side::Ask, n("0.7"), n("101.5"))
        );
        // A fill that was matched, and an event that is no fill, are not.
        let id = order.id().to_string();
        let own = fill(&id, "bid", "100", "1");
        assert_eq!(order.on_account(&own, rig.now).unmatched(&own), None);
        let other = update("nobody", "open");
        assert_eq!(order.on_account(&other, rig.now).unmatched(&other), None);
        // Several parts handed one event: matched if any took it.
        assert_eq!(Heard::NotMine.or(Heard::Fill), Heard::Fill);
        assert!(Heard::NotMine.or(Heard::NotMine).unmatched(&own).is_some());
    }

    #[test]
    fn a_refusal_ends_the_order_and_a_refused_cancel_leaves_it_to_the_venue() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        assert_eq!(order.on_refused("another", rig.now), None);
        assert_eq!(order.on_refused(&id, rig.now), Some(Refusal::Order));
        assert_eq!(order.ended(), Some(End::Refused));
        assert_eq!(order.on_refused(&id, rig.now), None);

        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        rig.run(|ctx| order.cancel(ctx));
        assert_eq!(order.on_refused(&id, rig.now), Some(Refusal::Cancel));
        assert_eq!(order.ended(), Some(End::Unknown));
        // It had filled after all: the venue's update says so.
        order.on_account(&update(&id, "filled"), rig.now);
        assert_eq!(order.ended(), Some(End::Filled));
    }

    #[test]
    fn an_amendment_reads_at_its_price_once_the_venue_states_it() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "101");
        let id = order.id().to_string();
        // Not amended before it is open.
        assert!(!rig.run(|ctx| order.amend(ctx, n("102"))).0);
        order.on_account(&update(&id, "open"), rig.now);
        assert!(rig.run(|ctx| order.amend(ctx, n("102"))).0);
        assert_eq!(
            (order.price(), order.amending()),
            (Some(n("101")), Some(n("102")))
        );
        order.on_account(&crate::testing::priced(&id, "open", "102"), rig.now);
        assert_eq!((order.price(), order.amending()), (Some(n("102")), None));
        // A refused amendment leaves the order resting as it was.
        rig.run(|ctx| order.amend(ctx, n("103")));
        assert_eq!(order.on_refused(&id, rig.now), Some(Refusal::Amend));
        assert_eq!(
            (order.state(), order.price()),
            (State::Open, Some(n("102")))
        );
    }
}
