//! **One order followed from sent to ended** (`add-algo-order-tracking`):
//! what the venue has acknowledged, what has filled, how it ended, and
//! whether it is stuck.
//!
//! A [`Tracked`] order is plain state. The algo feeds it what its callbacks
//! are handed ([`Tracked::on_account`], [`Tracked::on_refused`]) and steps it
//! ([`Tracked::step`]); it sends a cancel only inside that step, and reads
//! the time only from the [`Context`] it is handed. The same calls at the same
//! times send the same cancels.
//!
//! **How an order's end is told differs by account, and is decided here.**
//! Paper sends an order update. A real account tells an immediate-or-cancel
//! order that never rested by its fills alone, and one filled in part may
//! never be told as ended. So a resting order ends only by an update, and an
//! immediate one by an update, by fills reaching its size, or by the stuck
//! time passing with no word of it. The algo states no account kind.

use galata_wire::{Envelope, Event, Num, Side};

use crate::orders::{Context, Instrument, Order, Pricing, TimeInForce};
use crate::sizing::Touch;

/// **How long before an order is stuck**, and what is done about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
    pub fn place(ctx: &mut impl Context, order: Order) -> Tracked {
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
    /// hands `on_start`: open and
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
    pub fn cancel(&mut self, ctx: &mut impl Context) -> bool {
        if !matches!(self.state, State::Sent | State::Open) {
            return false;
        }
        self.send_cancel(ctx);
        true
    }

    fn send_cancel(&mut self, ctx: &mut impl Context) {
        self.state = State::Cancelling;
        self.cancels += 1;
        self.since = ctx.now_micros();
        ctx.cancel(&self.id);
    }

    /// **Ask for its price to change.** It reads as at the new price only
    /// once an order update states it. Nothing where it is not open.
    pub fn amend(&mut self, ctx: &mut impl Context, price: Num) -> bool {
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
    pub fn step(
        &mut self,
        ctx: &mut impl Context,
        settings: &Settings,
        touch: Option<Touch>,
    ) -> Stepped {
        let now = ctx.now_micros();
        if !self.is_live() || (self.state == State::Cancelling && ctx.withdrawal_owned(&self.id)) {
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
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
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
