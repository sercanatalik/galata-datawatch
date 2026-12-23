//! Shared order inputs and the effects available to managed controllers.
use galata_wire::{Event, Kind, Num, Side};
use serde::Deserialize;
use std::collections::BTreeMap;
/// One instrument, by venue and ticker as the bus names it.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct Instrument {
    /// `hyperliquid`, `derive-xyz`.
    pub venue: String,
    /// `BTC`, `BTC-20261225-60000-P`.
    pub ticker: String,
}

impl Instrument {
    /// An instrument by venue and ticker.
    pub fn new(venue: &str, ticker: &str) -> Instrument {
        Instrument {
            venue: venue.into(),
            ticker: ticker.into(),
        }
    }
}

/// How an order is priced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pricing {
    /// At the touch, whatever is not filled cancelled.
    Market,
    /// At this price or better.
    Limit(Num),
}

/// How long an order rests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeInForce {
    /// Until filled or cancelled.
    Gtc,
    /// Filled at once as far as it can be, the rest cancelled.
    Ioc,
    /// Post-only: refused rather than crossing the book. On a real account,
    /// the one way to rest an order that may face another algo's
    /// (`algo-pretrade-checks`); paper trading does not take it.
    Alo,
}

/// **An order an algo asks for.** Its strategy and account are the algo's
/// record's, never the algo's to choose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Order {
    /// The instrument.
    pub instrument: Instrument,
    /// Buy or sell.
    pub side: Side,
    /// In the instrument's unit.
    pub size: Num,
    /// Market or limit.
    pub pricing: Pricing,
    /// How long it rests.
    pub time_in_force: TimeInForce,
    /// Whether it only reduces the position.
    pub reduce_only: bool,
    /// A strategy it asks for: the runner sends the record's, whatever this
    /// says, so galata-markets never sees another.
    pub strategy: Option<String>,
}

impl Order {
    fn new(venue: &str, ticker: &str, side: Side, size: Num, pricing: Pricing) -> Order {
        Order {
            instrument: Instrument::new(venue, ticker),
            side,
            size,
            pricing,
            time_in_force: match pricing {
                Pricing::Market => TimeInForce::Ioc,
                Pricing::Limit(_) => TimeInForce::Gtc,
            },
            reduce_only: false,
            strategy: None,
        }
    }

    /// A limit buy, good till cancelled.
    pub fn limit_buy(venue: &str, ticker: &str, size: Num, price: Num) -> Order {
        Order::new(venue, ticker, Side::Bid, size, Pricing::Limit(price))
    }

    /// A limit sell, good till cancelled.
    pub fn limit_sell(venue: &str, ticker: &str, size: Num, price: Num) -> Order {
        Order::new(venue, ticker, Side::Ask, size, Pricing::Limit(price))
    }

    /// A market buy.
    pub fn market_buy(venue: &str, ticker: &str, size: Num) -> Order {
        Order::new(venue, ticker, Side::Bid, size, Pricing::Market)
    }

    /// A market sell.
    pub fn market_sell(venue: &str, ticker: &str, size: Num) -> Order {
        Order::new(venue, ticker, Side::Ask, size, Pricing::Market)
    }

    /// Reducing only.
    pub fn reduce_only(mut self) -> Order {
        self.reduce_only = true;
        self
    }
}

/// **Its record's limits**, in US dollars (`add-hyperliquid-algo-execution`):
/// what galata-markets and galata-exec refuse an order beyond, on a real
/// account. An algo may size by them, so that it trades within them rather
/// than be refused. A paper record has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct Limits {
    /// The most one order may be worth, reducing ones included.
    pub order_usd: Num,
    /// The most its position in one instrument may be worth.
    pub instrument_usd: Num,
    /// The most its positions together may be worth.
    pub gross_usd: Num,
}

/// **Its account as it stands**: each state kind's newest complete set.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Book {
    /// Each kind's rows: positions, orders, balances, margin.
    pub sets: BTreeMap<Kind, Vec<Event>>,
    /// **Each instrument resynced to the venue's, and when it last was**,
    /// in ms, as its positions stated when the book was read
    /// (`resync-algo-to-venue`): only a resync later than these is handed
    /// to `on_resync`. Empty on a paper account.
    pub resynced: BTreeMap<Instrument, u64>,
}

impl Book {
    /// Its open positions.
    pub fn positions(&self) -> Vec<&galata_wire::Position> {
        self.rows(Kind::Positions)
            .filter_map(|e| match e {
                Event::Position(p) => Some(p),
                _ => None,
            })
            .collect()
    }

    /// Its open orders.
    pub fn open_orders(&self) -> Vec<&galata_wire::Order> {
        self.rows(Kind::Orders)
            .filter_map(|e| match e {
                Event::Order(o) => Some(o),
                _ => None,
            })
            .collect()
    }

    /// Its spot balances, cash included.
    pub fn balances(&self) -> Vec<&galata_wire::Balance> {
        self.rows(Kind::Balances)
            .filter_map(|e| match e {
                Event::Balance(b) => Some(b),
                _ => None,
            })
            .collect()
    }

    fn rows(&self, kind: Kind) -> impl Iterator<Item = &Event> {
        self.sets.get(&kind).into_iter().flatten()
    }
}

/// Clock, instrument data and effects supplied by a runner or executor.
pub trait Context {
    /// Reserve a client id and queue placement.
    fn place(&mut self, order: Order) -> String;
    /// Queue withdrawal by client id.
    fn cancel(&mut self, client_order_id: &str);
    /// Whether the executor acknowledged responsibility for this cancellation.
    fn withdrawal_owned(&self, _id: &str) -> bool {
        false
    }
    /// Queue a revision of a working order.
    fn amend(&mut self, client_order_id: &str, price: Option<Num>, size: Option<Num>);
    /// Current input time.
    fn now_micros(&self) -> i64;
    /// Whether new risk is paused.
    fn paused(&self) -> bool;
    /// Instrument precision and constraints.
    fn terms(&self, venue: &str, ticker: &str) -> Option<&galata_wire::Instrument>;
    /// Effective risk limits.
    fn limits_for(&self, venue: &str, ticker: &str) -> Option<Limits>;
}
