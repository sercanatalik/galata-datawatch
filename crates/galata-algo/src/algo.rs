//! **What an algo is**: the trait a private crate implements, what it
//! declares, and the handle it places orders through.

use std::collections::BTreeMap;
use std::time::Duration;

use galata_wire::{Envelope, Event, Kind, Num, Side};
use serde::Deserialize;

/// **An algo**: called with the market data, account events and signals it
/// declared, one call at a time, never concurrently.
///
/// Every callback is synchronous. An order is not sent from inside one: it is
/// asked of [`Ctx`], and the runner sends it through galata-markets once the
/// callback returns. Nothing here can reach the bus or a venue.
///
/// ```
/// use galata_algo::{Algo, Book, Ctx, Declared, Order, Scope};
/// use galata_wire::{Envelope, Event, Kind};
///
/// /// Buys 0.01 of its scope's first instrument once, at the first ask.
/// struct Once { done: bool }
///
/// impl Algo for Once {
///     fn declare(&self, scope: &Scope) -> Declared {
///         Declared::market(scope.instruments(), [Kind::Quotes])
///     }
///     fn on_start(&mut self, _ctx: &mut Ctx, book: &Book) {
///         // A restart starts with what the account already holds.
///         self.done = !book.positions().is_empty();
///     }
///     fn on_market(&mut self, ctx: &mut Ctx, envelope: &Envelope) {
///         if let Event::Quote(q) = &envelope.event
///             && let Some(ask) = q.ask_px
///             && let (Some(venue), Some(ticker)) = (envelope.venue(), envelope.ticker())
///             && !self.done
///         {
///             let size = "0.01".parse().unwrap();
///             ctx.place(Order::limit_buy(venue.as_str(), ticker.as_str(), size, ask));
///             self.done = true;
///         }
///     }
/// }
/// ```
pub trait Algo: Send {
    /// What it wants handed to it, given its **scope**: the instruments its
    /// record lets it trade (`add-algo-scope`). Typically the scope's
    /// instruments and the kinds it wants of them; it may add instruments of
    /// its own, which it reads and may not trade. Asked once, at the
    /// runner's start; a change of scope restarts the runner.
    fn declare(&self, scope: &Scope) -> Declared;

    /// Started, or started again after being enabled, with its account as it
    /// stands: its positions, open orders, balances and margin.
    fn on_start(&mut self, ctx: &mut Ctx, book: &Book);

    /// A market event of a declared instrument and kind.
    fn on_market(&mut self, _ctx: &mut Ctx, _envelope: &Envelope) {}

    /// An event of its own paper account: a fill, an order's update, a
    /// complete set of its positions, orders, balances or margin.
    fn on_account(&mut self, _ctx: &mut Ctx, _envelope: &Envelope) {}

    /// A declared signal's newest row, once per new `asof`.
    fn on_signal(&mut self, _ctx: &mut Ctx, _row: &SignalRow) {}

    /// The declared timer.
    fn on_timer(&mut self, _ctx: &mut Ctx) {}

    /// An order, amendment or cancellation it asked for was refused by
    /// galata-markets, with the reason it gave.
    fn on_refused(&mut self, _ctx: &mut Ctx, _client_order_id: &str, _reason: &str) {}
}

/// One instrument, by venue and ticker as the bus names it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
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

/// **An algo's scope**: the instruments its record lets it trade, possibly
/// none, possibly across venues. galata-markets refuses an order outside it,
/// and the runner refuses one before sending it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "Vec<ScopeEntry>")]
pub struct Scope {
    instruments: Vec<Instrument>,
}

/// A scope entry as the record holds it; the dex is galata-markets' alone.
#[derive(Deserialize)]
struct ScopeEntry {
    venue: String,
    ticker: String,
}

impl From<Vec<ScopeEntry>> for Scope {
    fn from(entries: Vec<ScopeEntry>) -> Scope {
        Scope::new(
            entries
                .into_iter()
                .map(|e| Instrument::new(&e.venue, &e.ticker)),
        )
    }
}

impl Scope {
    /// A scope of these instruments, each once.
    pub fn new(instruments: impl IntoIterator<Item = Instrument>) -> Scope {
        let mut instruments: Vec<Instrument> = instruments.into_iter().collect();
        instruments.sort();
        instruments.dedup();
        Scope { instruments }
    }

    /// Its instruments.
    pub fn instruments(&self) -> Vec<Instrument> {
        self.instruments.clone()
    }

    /// Whether it lets the algo trade this instrument.
    pub fn contains(&self, venue: &str, ticker: &str) -> bool {
        self.instruments
            .iter()
            .any(|i| i.venue == venue && i.ticker == ticker)
    }

    /// Whether it holds this ticker on any venue.
    pub fn has_ticker(&self, ticker: &str) -> bool {
        self.instruments.iter().any(|i| i.ticker == ticker)
    }

    /// Whether it is empty: the algo may trade nothing.
    pub fn is_empty(&self) -> bool {
        self.instruments.is_empty()
    }
}

/// One signal it reads: the newest rows of a signal and horizon, optionally
/// of one measure or one instrument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalAsk {
    /// `varcov`, `carry`, `realvol`.
    pub signal: String,
    /// `1d`, `30m`.
    pub horizon: String,
    /// One measure only.
    pub measure: Option<String>,
    /// One instrument only.
    pub ticker: Option<String>,
}

impl SignalAsk {
    /// Every row of a signal and horizon.
    pub fn new(signal: &str, horizon: &str) -> SignalAsk {
        SignalAsk {
            signal: signal.into(),
            horizon: horizon.into(),
            measure: None,
            ticker: None,
        }
    }
}

/// **What an algo wants handed to it**, declared once.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Declared {
    /// The instruments whose market data it reads.
    pub instruments: Vec<Instrument>,
    /// Which kinds of their market data: quotes, trades, marks.
    pub kinds: Vec<Kind>,
    /// The signals it reads.
    pub signals: Vec<SignalAsk>,
    /// How often its signals are asked for. 60 s when not set.
    pub signal_every: Option<Duration>,
    /// A timer, where it wants one.
    pub timer: Option<Duration>,
    /// **The counters it keeps of its own events** (`add-controlroom-algos`),
    /// by name: a stop, a trim, whatever it finds worth counting. The runner
    /// reports each one's count since the run began and knows none by name.
    pub counters: Vec<String>,
}

impl Declared {
    /// Market data of these instruments, of these kinds.
    pub fn market(
        instruments: impl IntoIterator<Item = Instrument>,
        kinds: impl IntoIterator<Item = Kind>,
    ) -> Declared {
        Declared {
            instruments: instruments.into_iter().collect(),
            kinds: kinds.into_iter().collect(),
            ..Declared::default()
        }
    }

    /// And these signals.
    pub fn with_signals(mut self, signals: impl IntoIterator<Item = SignalAsk>) -> Declared {
        self.signals.extend(signals);
        self
    }

    /// And a timer.
    pub fn with_timer(mut self, every: Duration) -> Declared {
        self.timer = Some(every);
        self
    }

    /// And these counters, each a galata token; a name given twice is kept
    /// once.
    pub fn with_counters<'a>(mut self, names: impl IntoIterator<Item = &'a str>) -> Declared {
        for name in names {
            if !self.counters.iter().any(|c| c == name) {
                self.counters.push(name.to_string());
            }
        }
        self
    }

    /// Whether a market event is one it declared.
    pub fn wants(&self, envelope: &Envelope) -> bool {
        let (Some(venue), Some(ticker)) = (envelope.venue(), envelope.ticker()) else {
            return false;
        };
        self.kinds.contains(&envelope.kind())
            && self
                .instruments
                .iter()
                .any(|i| i.venue == venue.as_str() && i.ticker == ticker.as_str())
    }

    /// The market window's filters: one wildcard per instrument (design D7).
    pub fn market_filters(&self) -> Vec<String> {
        let mut filters: Vec<String> = self
            .instruments
            .iter()
            .map(|i| format!("markets.{}.{}.>", i.venue, i.ticker))
            .collect();
        filters.sort();
        filters.dedup();
        filters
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

/// What an algo asked for in one callback, sent once it returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Intent {
    /// Place an order under this client id.
    Place {
        /// The id the runner gave it: `<name>-<run>-<seq>`.
        client_order_id: String,
        /// The order.
        order: Order,
    },
    /// Change a resting limit's price, size or both.
    Amend {
        /// The order.
        client_order_id: String,
        /// Its new price.
        price: Option<Num>,
        /// Its new size.
        size: Option<Num>,
    },
    /// Cancel one order.
    Cancel {
        /// The order.
        client_order_id: String,
    },
    /// Cancel every open order the algo placed.
    CancelAll,
}

/// **The algo's handle in a callback**: the time, and what it asks to send.
#[derive(Debug)]
pub struct Ctx<'a> {
    pub(crate) now_micros: i64,
    pub(crate) ids: &'a mut crate::ids::Ids,
    pub(crate) intents: Vec<Intent>,
    pub(crate) terms: &'a BTreeMap<Instrument, galata_wire::Instrument>,
    pub(crate) limits: Option<&'a Limits>,
    pub(crate) paused: bool,
    pub(crate) counts: &'a mut BTreeMap<String, u64>,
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

impl Ctx<'_> {
    /// Now, as the runner read it for this call, in micros since the epoch.
    pub fn now_micros(&self) -> i64 {
        self.now_micros
    }

    /// **An instrument's terms**, as the runner last knew them
    /// (`add-algo-instrument-terms`): its size step (`lot_size`), minimum size,
    /// minimum notional and tick, read from galata-markets at the runner's
    /// start and replaced by each newer instrument message. `None` for an
    /// instrument it did not declare, or whose terms are not yet known.
    pub fn terms(&self, venue: &str, ticker: &str) -> Option<&galata_wire::Instrument> {
        self.terms.get(&Instrument::new(venue, ticker))
    }

    /// Its record's limits, where it states them: a real account's always do.
    pub fn limits(&self) -> Option<&Limits> {
        self.limits
    }

    /// **Whether its record says paused** (`add-controlroom-algos`): while it
    /// does, galata-markets refuses every order that would open or add to a
    /// position, and takes one that only reduces it. An algo that reads this
    /// asks for no order it would be refused.
    pub fn paused(&self) -> bool {
        self.paused
    }

    /// **Add one to a counter it declared.**
    ///
    /// # Panics
    ///
    /// On a name it did not declare, which the runner records as the algo's
    /// failure: a count nobody declared is a count nobody reads.
    pub fn count(&mut self, name: &str) {
        match self.counts.get_mut(name) {
            Some(count) => *count += 1,
            None => panic!("the counter {name} was not declared"),
        }
    }

    /// Ask for an order to be placed; its client id, which every later event
    /// of the order carries.
    pub fn place(&mut self, order: Order) -> String {
        let client_order_id = self.ids.next_id();
        self.intents.push(Intent::Place {
            client_order_id: client_order_id.clone(),
            order,
        });
        client_order_id
    }

    /// Ask for a resting limit's price, size or both to change.
    pub fn amend(&mut self, client_order_id: &str, price: Option<Num>, size: Option<Num>) {
        self.intents.push(Intent::Amend {
            client_order_id: client_order_id.into(),
            price,
            size,
        });
    }

    /// Ask for one order to be cancelled.
    pub fn cancel(&mut self, client_order_id: &str) {
        self.intents.push(Intent::Cancel {
            client_order_id: client_order_id.into(),
        });
    }

    /// Ask for every open order it placed to be cancelled.
    pub fn cancel_all(&mut self) {
        self.intents.push(Intent::CancelAll);
    }
}

/// **Its account as it stands**: each state kind's newest complete set.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Book {
    /// Each kind's rows: positions, orders, balances, margin.
    pub sets: BTreeMap<Kind, Vec<Event>>,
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

/// **One signal row**, as galata-markets answers `/v1/signals/latest`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SignalRow {
    /// What the number is.
    pub signal: String,
    /// Its horizon.
    pub horizon: String,
    /// Its measure.
    pub measure: String,
    /// The instrument, or the first of a pair.
    pub ticker_i: String,
    /// The second of a pair.
    pub ticker_j: Option<String>,
    /// The step ahead of a forecast of several (`jump_risk`'s 1..72): each
    /// step is its own row, handed once per `asof`. `None` where galata-markets
    /// gives none.
    #[serde(default)]
    pub h: Option<i64>,
    /// The end of the bar a forecast step is for. `None` where galata-markets
    /// gives none.
    #[serde(default)]
    pub target_micros: Option<i64>,
    /// The number, or `None` with `absent` saying why. A statistic, not money.
    pub value: Option<f64>,
    /// Why there is no number.
    pub absent: Option<String>,
    /// The close it stands on.
    pub asof_micros: i64,
    /// When it became known.
    pub computed_micros: i64,
    /// The run that computed it.
    pub run_id: String,
}
