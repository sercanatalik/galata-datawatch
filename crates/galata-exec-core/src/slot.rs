//! **One wanted order, kept in place** (`add-algo-order-tracking`).
//!
//! An algo tells a [`Slot`] the order it wants, or that it wants none, and
//! steps it. The slot works out what to send: it places the order where it
//! holds none, cancels one that is no longer the wanted one, and places the
//! new one only once that cancel is confirmed. It never has two orders out.
//!
//! Like the [`Tracked`] order it holds, a slot is plain state: it sends only
//! inside [`Slot::step`], and reads the time only from the [`Context`] it is
//! handed.

use galata_wire::{Envelope, Num, Side};

use crate::orders::{Context, Instrument, Order};
use crate::sizing::{Touch, valid_price};
use crate::tracked::{End, Heard, Kept, Refusal, Settings, State, Stepped, Stuck, Tracked, names};

/// **The order a slot is to hold.**
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Follow {
    /// How far from its own side of the touch the order rests, as a fraction
    /// of it: 0 is at the touch, and more is further from the market.
    pub distance: Num,
    /// The least time between two repricings of one order.
    pub every_micros: i64,
}

/// A slot's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
    /// (`cancel_all`) and starts each of its slots over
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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

    /// The instrument bound to this controller even when it has no order.
    pub fn instrument(&self) -> &Instrument {
        &self.instrument
    }

    /// The side this slot maintains.
    pub fn side(&self) -> Side {
        self.side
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

    fn wanted(&self, ctx: &impl Context, touch: Option<Touch>) -> Wanted {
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
    pub fn cancel(&mut self, ctx: &mut impl Context) -> bool {
        self.order.as_mut().is_some_and(|order| order.cancel(ctx))
    }

    /// **The stuck checks alone**, with nothing placed or moved: what
    /// [`step`](Slot::step) does first. For an algo holding several slots
    /// that checks each before it brings any to its wanted order. Called
    /// again at the same instant, it does nothing more.
    pub fn check(&mut self, ctx: &mut impl Context, touch: Option<Touch>) -> Did {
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
    pub fn step(&mut self, ctx: &mut impl Context, touch: Option<Touch>, position: Num) -> Did {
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

impl Slot {
    /// Withdraw the desired quote on the next controller step.
    pub fn withdraw(&mut self) {
        self.want(None);
    }
}
