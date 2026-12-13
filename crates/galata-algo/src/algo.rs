//! **What an algo is**: the trait a private crate implements, what it
//! declares, and the handle it places orders through.

use std::collections::BTreeMap;
use std::time::Duration;

use galata_wire::params::{self, Applies, ParamSpec, Per, Typed, Values};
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

    /// **Its chains' options as the venue lists them** (`add-derive-algo-
    /// execution`, design D8): at the start, every option each chain admits;
    /// after, each option newly admitted and each no longer admitted, listed
    /// or delisted, expired or past the horizon. Never restarts the runner.
    fn on_listing(&mut self, _ctx: &mut Ctx, _listing: &ChainListing) {}

    /// **Its position in `instrument` was resynced to the venue's**
    /// (`resync-algo-to-venue`): on a real account, a trade it did not place
    /// in an instrument it alone trades, or a difference no fill explained,
    /// was taken as its own. The position set that says so was handed
    /// through [`Algo::on_account`] just before, and `book` is its account
    /// as it then stands: its positions and open orders as their newest
    /// sets gave them. This says that whatever else it keeps for the
    /// instrument (a level, an entry, orders sized for the old position) no
    /// longer follows from its own trading. Handed once per resync, only
    /// while it runs: a resync from before a start is in the positions the
    /// start gave. An algo that keeps nothing of the kind ignores it.
    fn on_resync(&mut self, _ctx: &mut Ctx, _instrument: &Instrument, _book: &Book) {}

    /// **Its own check of each order it tracks**, for its runner's report
    /// (`algo-runner`): [`crate::tracked::Tracked::check`] of each one not
    /// ended. Asked after every callback. An algo that tracks no order with
    /// [`crate::tracked::Tracked`] reports none, which is the default.
    fn checks(&self) -> Vec<crate::tracked::Check> {
        Vec::new()
    }
}

/// **What changed in one chain's listing**, for [`Algo::on_listing`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainListing {
    /// The venue.
    pub venue: String,
    /// The chain's underlying.
    pub underlying: String,
    /// Options it now admits that it did not.
    pub listed: Vec<ListedOption>,
    /// Options it admitted and no longer does, by ticker.
    pub delisted: Vec<String>,
}

/// **One option a chain admits**, as the venue lists it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct ListedOption {
    /// galata's ticker: the venue's name.
    pub ticker: String,
    /// The strike, as the venue printed it.
    pub strike: String,
    /// Its expiry, as the venue states it.
    pub expiry_micros: i64,
    /// `call` or `put`.
    pub right: String,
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
///
/// An entry may state its instrument's **asset class** (`add-algo-params`),
/// which the operator sets on the record: a limit or a param set per class
/// takes the class's figure for it. A change of class is a change of scope,
/// and restarts the runner.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "Vec<ScopeEntry>")]
pub struct Scope {
    instruments: Vec<Instrument>,
    classes: BTreeMap<Instrument, String>,
    chains: Vec<Chain>,
}

/// **An option chain in a scope** (`add-derive-algo-execution`, design D8):
/// a venue's listed options on one underlying, expiring within a horizon of
/// whole days at the time of an order. A listing or an expiry within it
/// changes no scope.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Chain {
    /// The venue that lists the options: `derive-xyz`.
    pub venue: String,
    /// Their underlying: `BTC`.
    pub underlying: String,
    /// The horizon, in whole days.
    pub max_days: u32,
    /// The class of every option it admits, where its entry states one.
    pub class: Option<String>,
}

const DAY_MICROS: i64 = 86_400_000_000;

/// **Midnight UTC of an option name's expiry day**, in micros, with its
/// underlying: `BTC-20261225-60000-P` is BTC and 2026-12-25. `None` for a
/// name that is no option's.
pub fn option_expiry_day(ticker: &str) -> Option<(&str, i64)> {
    let underlying = galata_wire::exec::checks::option_underlying(ticker)?;
    let date = ticker.split('-').nth(1)?;
    let (y, m, d) = (
        date[..4].parse::<i64>().ok()?,
        date[4..6].parse::<i64>().ok()?,
        date[6..].parse::<i64>().ok()?,
    );
    // Days from 1970-01-01 to a civil date (H. Hinnant's days_from_civil).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some((underlying, days * DAY_MICROS))
}

impl Chain {
    /// **Whether it admits `venue:ticker` at `now_micros`**: an option of its
    /// underlying whose expiry day, as the name states it, has not ended and
    /// starts within the horizon. galata-markets judges again by the venue's
    /// own expiry time and listing.
    pub fn admits(&self, venue: &str, ticker: &str, now_micros: i64) -> bool {
        let Some((underlying, day)) = option_expiry_day(ticker) else {
            return false;
        };
        venue == self.venue
            && underlying == self.underlying
            && day + DAY_MICROS > now_micros
            && day <= now_micros.saturating_add(i64::from(self.max_days) * DAY_MICROS)
    }
}

/// A scope entry as the record holds it; the dex is galata-markets' alone.
#[derive(Deserialize)]
struct ScopeEntry {
    venue: String,
    #[serde(default)]
    ticker: String,
    #[serde(default)]
    class: Option<String>,
    #[serde(default)]
    chain: Option<String>,
    #[serde(default)]
    max_days: Option<u32>,
}

impl From<Vec<ScopeEntry>> for Scope {
    fn from(entries: Vec<ScopeEntry>) -> Scope {
        let (chains, entries): (Vec<ScopeEntry>, Vec<ScopeEntry>) =
            entries.into_iter().partition(|e| e.chain.is_some());
        let mut scope = Scope::new(entries.iter().map(|e| Instrument::new(&e.venue, &e.ticker)));
        for entry in entries {
            if let Some(class) = entry.class {
                scope
                    .classes
                    .insert(Instrument::new(&entry.venue, &entry.ticker), class);
            }
        }
        for entry in chains {
            scope.chains.push(Chain {
                venue: entry.venue,
                underlying: entry.chain.unwrap_or_default(),
                max_days: entry.max_days.unwrap_or_default(),
                class: entry.class,
            });
        }
        scope.chains.sort();
        scope.chains.dedup();
        scope
    }
}

impl Scope {
    /// A scope of these instruments, each once.
    pub fn new(instruments: impl IntoIterator<Item = Instrument>) -> Scope {
        let mut instruments: Vec<Instrument> = instruments.into_iter().collect();
        instruments.sort();
        instruments.dedup();
        Scope {
            instruments,
            classes: BTreeMap::new(),
            chains: Vec::new(),
        }
    }

    /// The same scope, with a chain.
    pub fn with_chain(mut self, chain: Chain) -> Scope {
        self.chains.push(chain);
        self.chains.sort();
        self.chains.dedup();
        self
    }

    /// Its chains.
    pub fn chains(&self) -> &[Chain] {
        &self.chains
    }

    /// **Whether it lets the algo trade `venue:ticker` at `now_micros`**: an
    /// instrument it names, or an option one of its chains admits.
    pub fn admits(&self, venue: &str, ticker: &str, now_micros: i64) -> bool {
        self.contains(venue, ticker)
            || self
                .chains
                .iter()
                .any(|c| c.admits(venue, ticker, now_micros))
    }

    /// The same scope, stating `instrument`'s asset class.
    pub fn with_class(mut self, instrument: Instrument, class: &str) -> Scope {
        self.classes.insert(instrument, class.into());
        self
    }

    /// **An instrument's asset class**, where its entry states one; for an
    /// option no entry names, its chain's.
    pub fn class(&self, venue: &str, ticker: &str) -> Option<&str> {
        self.classes
            .get(&Instrument::new(venue, ticker))
            .map(String::as_str)
            .or_else(|| {
                let (underlying, _) = option_expiry_day(ticker)?;
                self.chains
                    .iter()
                    .find(|c| c.venue == venue && c.underlying == underlying)
                    .and_then(|c| c.class.as_deref())
            })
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

    /// Whether it holds this ticker on any venue, or a chain of its
    /// option's underlying.
    pub fn has_ticker(&self, ticker: &str) -> bool {
        self.instruments.iter().any(|i| i.ticker == ticker)
            || option_expiry_day(ticker)
                .is_some_and(|(u, _)| self.chains.iter().any(|c| c.underlying == u))
    }

    /// Whether it is empty: the algo may trade nothing.
    pub fn is_empty(&self) -> bool {
        self.instruments.is_empty() && self.chains.is_empty()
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
    /// **The params it can be tuned by** (`add-algo-params`): each with its
    /// kind, default, range, how it is set, when a change reaches it and which
    /// direction adds risk. The runner reports them and knows none by name.
    pub params: Vec<galata_wire::params::ParamSpec>,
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

    /// And these params. The runner refuses to start an algo whose params
    /// contradict themselves: a name given twice, a default outside its range.
    pub fn with_params(
        mut self,
        params: impl IntoIterator<Item = galata_wire::params::ParamSpec>,
    ) -> Declared {
        self.params.extend(params);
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
    pub(crate) follows: Vec<Instrument>,
    pub(crate) chain_options: &'a BTreeMap<(String, String), Vec<ListedOption>>,
    pub(crate) terms: &'a BTreeMap<Instrument, galata_wire::Instrument>,
    pub(crate) declared: &'a [Instrument],
    pub(crate) funding: &'a BTreeMap<Instrument, StatedFunding>,
    pub(crate) limits: Option<&'a RecordLimits>,
    pub(crate) paused: bool,
    pub(crate) counts: &'a mut BTreeMap<String, u64>,
    pub(crate) scope: &'a Scope,
    pub(crate) params: Params<'a>,
}

/// **A perpetual's funding as its venue last stated it**, as the runner keeps
/// it: the rate, when it was stated, and the next payment time where the
/// venue's own message stated one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StatedFunding {
    pub(crate) rate: Num,
    pub(crate) stated_micros: i64,
    pub(crate) next_micros: Option<i64>,
}

/// **What an algo's params read**: its declaration, its record's values now,
/// and its record's values at its last start.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Params<'a> {
    pub(crate) declared: &'a [ParamSpec],
    pub(crate) live: Option<&'a Values>,
    pub(crate) at_start: &'a Values,
}

impl Params<'_> {
    fn spec(&self, name: &str) -> &ParamSpec {
        self.declared
            .iter()
            .find(|p| p.name == name)
            .unwrap_or_else(|| panic!("the param {name} was not declared"))
    }

    fn values(&self, spec: &ParamSpec) -> &Values {
        static NONE: std::sync::OnceLock<Values> = std::sync::OnceLock::new();
        match spec.applies {
            Applies::Live => self.live.unwrap_or_else(|| NONE.get_or_init(Values::new)),
            Applies::AtStart => self.at_start,
        }
    }

    pub(crate) fn resolve(&self, name: &str, class: Option<&str>, key: Option<&str>) -> Typed {
        let spec = self.spec(name);
        params::resolve(spec, self.values(spec), class, key)
    }

    /// Each param's value in use, per class or instrument of `scope` where set
    /// so, as JSON the record would hold.
    pub(crate) fn in_use(&self, scope: &Scope) -> Values {
        let mut out = Values::new();
        for spec in self.declared {
            let as_json = |t: Typed| match t {
                Typed::Num(n) => serde_json::Value::String(n.normalize().to_string()),
                Typed::Int(i) => serde_json::Value::from(i),
                Typed::Bool(b) => serde_json::Value::Bool(b),
                Typed::Choice(c) => serde_json::Value::String(c),
            };
            let value = match spec.per {
                Per::Algo => as_json(self.resolve(&spec.name, None, None)),
                Per::Class => {
                    let classes: std::collections::BTreeSet<&str> = scope
                        .classes
                        .values()
                        .chain(scope.chains.iter().filter_map(|c| c.class.as_ref()))
                        .map(String::as_str)
                        .collect();
                    serde_json::Value::Object(
                        classes
                            .into_iter()
                            .map(|c| {
                                (
                                    c.to_string(),
                                    as_json(self.resolve(&spec.name, Some(c), None)),
                                )
                            })
                            .collect(),
                    )
                }
                Per::Instrument => serde_json::Value::Object(
                    scope
                        .instruments
                        .iter()
                        .map(|i| {
                            let key = params::instrument_key(&i.venue, &i.ticker);
                            let v = as_json(self.resolve(&spec.name, None, Some(&key)));
                            (key, v)
                        })
                        .collect(),
                ),
            };
            out.insert(spec.name.clone(), value);
        }
        out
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

/// **A class's own figures** (`add-algo-params`): where stated, they take the
/// place of the record's per-order and per-instrument limits for the
/// instruments of that class. Gross has no class figure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
pub struct ClassLimits {
    /// The most one order on an instrument of the class may be worth.
    #[serde(default)]
    pub order_usd: Option<Num>,
    /// The most its position in one instrument of the class may be worth.
    #[serde(default)]
    pub instrument_usd: Option<Num>,
}

/// **The limits a record states**: its defaults and each class's figures.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RecordLimits {
    /// The defaults, and gross.
    #[serde(flatten)]
    pub defaults: Limits,
    /// Each class's own figures, by class.
    #[serde(default)]
    pub classes: BTreeMap<String, ClassLimits>,
}

impl RecordLimits {
    /// The limits in force for an instrument of `class`: its class's figures
    /// where stated, else the defaults; gross always the record's.
    pub fn for_class(&self, class: Option<&str>) -> Limits {
        let own = class
            .and_then(|c| self.classes.get(c))
            .copied()
            .unwrap_or_default();
        Limits {
            order_usd: own.order_usd.unwrap_or(self.defaults.order_usd),
            instrument_usd: own.instrument_usd.unwrap_or(self.defaults.instrument_usd),
            gross_usd: self.defaults.gross_usd,
        }
    }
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

    /// **An instrument's fee rule** (`add-algo-market-helpers`): its venue's
    /// maker and taker rates, any fixed charge and cap, and the rule's name.
    /// It is the venue's base tier, which the paper venue charges and which
    /// an account's own tier can differ from. `None` for an instrument it did
    /// not declare, or on a venue with no rule stated. Hand it to
    /// [`crate::costs::fee`] and [`crate::costs::round_trip`].
    pub fn fees(&self, venue: &str, ticker: &str) -> Option<crate::costs::FeeRule> {
        self.declared
            .contains(&Instrument::new(venue, ticker))
            .then(|| crate::costs::FeeRule::base(venue))
            .flatten()
    }

    /// **A perpetual's funding, as its venue last stated it**
    /// (`add-algo-market-helpers`): the rate, the interval it is for, when it
    /// is next paid, and when it was stated. The runner follows it for every
    /// instrument the algo declares, whether or not the algo declared funding
    /// among the kinds it is handed. The algo judges its age by
    /// `stated_micros`.
    ///
    /// `next_micros` is the venue's own where its message stated one, else
    /// the end of the interval now running; `None` on a venue that pays
    /// continuously. The whole answer is `None` before the first rate is
    /// known, for an instrument it did not declare, and on a venue whose
    /// funding rule is not stated.
    pub fn funding(&self, venue: &str, ticker: &str) -> Option<crate::costs::Funding> {
        let stated = self.funding.get(&Instrument::new(venue, ticker))?;
        let rule = galata_wire::costs::funding_rule(venue)?;
        Some(crate::costs::Funding {
            rate: stated.rate,
            interval_micros: rule.interval_micros,
            next_micros: match rule.paid {
                galata_wire::costs::Paid::Continuously => None,
                galata_wire::costs::Paid::OnTheInterval => stated
                    .next_micros
                    .filter(|next| *next > self.now_micros)
                    .or_else(|| rule.next_micros(self.now_micros)),
            },
            stated_micros: stated.stated_micros,
        })
    }

    /// Its record's limits, where it states them: a real account's always do.
    /// These are its defaults; an instrument whose class has its own figures
    /// is limited by [`Ctx::limits_for`].
    pub fn limits(&self) -> Option<&Limits> {
        self.limits.map(|l| &l.defaults)
    }

    /// **The limits in force for one instrument** (`add-algo-params`): its
    /// class's figures where the record states them, else the defaults, and
    /// the record's gross, as the record now stands. `None` where the record
    /// states no limits.
    pub fn limits_for(&self, venue: &str, ticker: &str) -> Option<Limits> {
        self.limits
            .map(|l| l.for_class(self.scope.class(venue, ticker)))
    }

    /// **An instrument's asset class** (`add-algo-params`), as its scope entry
    /// states it; `None` where it states none.
    pub fn class(&self, venue: &str, ticker: &str) -> Option<&str> {
        self.scope.class(venue, ticker)
    }

    /// **A param set for the algo** (`add-algo-params`): its record's value
    /// where one is set and fits its declaration, else its default. A live
    /// param reads the record as it now stands; one taken at start, as it
    /// stood at the algo's last start.
    ///
    /// # Panics
    ///
    /// On a name it did not declare, which the runner records as the algo's
    /// failure.
    pub fn param(&self, name: &str) -> Typed {
        self.params.resolve(name, None, None)
    }

    /// **A param for one instrument**: its value for the instrument's class
    /// where the param is set per class, for the instrument where it is set
    /// per instrument, or the algo's where it is set for the algo.
    ///
    /// # Panics
    ///
    /// On a name it did not declare.
    pub fn param_for(&self, name: &str, venue: &str, ticker: &str) -> Typed {
        let key = params::instrument_key(venue, ticker);
        self.params
            .resolve(name, self.scope.class(venue, ticker), Some(&key))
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

    /// **The options one of its chains admits**, as last listed: every
    /// option, whatever the phase it was listed in. Empty for a chain not
    /// yet listed, or none of its.
    pub fn chain_options(&self, venue: &str, underlying: &str) -> &[ListedOption] {
        self.chain_options
            .get(&(venue.to_string(), underlying.to_string()))
            .map_or(&[], Vec::as_slice)
    }

    /// **Ask to follow an option one of its chains admits**
    /// (`add-derive-algo-execution`): galata-markets adds it to the shared
    /// watchlist, and once capture follows it, the algo is handed its market
    /// data of the kinds it declared, and its terms. Refused, as
    /// [`Algo::on_refused`] under the id `follow:<venue>:<ticker>`, where no
    /// chain admits it or the watchlist does not take it.
    pub fn follow(&mut self, instrument: Instrument) {
        if !self.follows.contains(&instrument) {
            self.follows.push(instrument);
        }
    }
}

/// **Its account as it stands**: each state kind's newest complete set.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Book {
    /// Each kind's rows: positions, orders, balances, margin.
    pub sets: BTreeMap<Kind, Vec<Event>>,
    /// **Each instrument resynced to the venue's, and when it last was**,
    /// in ms, as its positions stated when the book was read
    /// (`resync-algo-to-venue`): only a resync later than these is handed
    /// to [`Algo::on_resync`]. Empty on a paper account.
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
    /// The step ahead of a forecast of several (1..72, say): each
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
