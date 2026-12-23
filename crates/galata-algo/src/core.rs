//! **The runner's core**: what one algo is handed, and what it sends, with
//! no bus, no HTTP and no clock of its own, so every rule here is tested by
//! handing it inputs.
//!
//! ```text
//!   Record (enabled?) --+
//!   Book (on enable) ---+--> Core --> the algo's callbacks --> Sends
//!   Market, Account,    |                                       |
//!   Signal, Timer ------+               refusals <--------------+
//! ```
//!
//! **While disabled the algo is handed nothing and nothing is sent.** Enabling
//! asks for the book; the algo is started with it, and only then handed data.
//! **A callback that panics is a failure**: nothing it asked for is sent, and
//! the runner stops so that its service manager starts it again.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};

use galata_wire::Envelope;
use serde::Deserialize;

use crate::algo::{Algo, Book, Ctx, Declared, Instrument, Intent, RecordLimits, Scope, SignalRow};
use crate::ids::Ids;

/// An algo's record, as much of it as the runner reads: never the digest.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Record {
    /// The strategy every order is placed under.
    pub strategy: String,
    /// Its account's venue: `paper`, or a real venue galata-exec trades
    /// (`add-hyperliquid-algo-execution`). A record from before reads as paper.
    #[serde(default = "paper")]
    pub venue: String,
    /// Its account.
    pub alias: String,
    /// The instruments it may trade; none where the record names none.
    #[serde(default)]
    pub scope: Scope,
    /// Its limits, which a real account's record always states.
    #[serde(default)]
    pub limits: Option<RecordLimits>,
    /// Whether it may trade.
    pub enabled: bool,
    /// Whether it is paused: it may reduce a position and open or add to
    /// none (`add-controlroom-algos`). A record from before reads as not.
    #[serde(default)]
    pub paused: bool,
    /// **The values set for its params** (`add-algo-params`), by name; a
    /// param with none set takes its declared default. A record from before
    /// holds none.
    #[serde(default)]
    pub params: galata_wire::params::Values,
}

fn paper() -> String {
    galata_broker::PAPER_VENUE.to_string()
}

/// A signal row's key: signal, horizon, measure, the instruments and the
/// step ahead. A forecast of several steps answers one row per step at one
/// `asof`, and each is handed.
type SignalKey = (String, String, String, String, Option<String>, Option<i64>);

/// **How far through the touch a real market order may fill**: 0.5%.
pub const MARKET_REACH: &str = "0.005";

fn market_reach() -> galata_wire::Num {
    MARKET_REACH.parse().expect("a decimal")
}

/// The nearest valid price at or above (`up`) or at or below `price`: on
/// the tick grid and within the instrument's significant figures.
fn valid_price(
    terms: &galata_wire::Instrument,
    price: galata_wire::Num,
    up: bool,
) -> Option<galata_wire::Num> {
    if terms.tick_size <= galata_wire::Num::ZERO || price <= galata_wire::Num::ZERO {
        return None;
    }
    let mut step = terms.tick_size;
    for _ in 0..24 {
        let units = price / step;
        let rounded = if up { units.ceil() } else { units.floor() } * step;
        if terms.price_is_valid(rounded) {
            return Some(rounded.normalize());
        }
        step *= galata_wire::Num::TEN;
    }
    None
}

/// What the core is handed.
#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    /// Its record as it now stands; `None` where it was deleted.
    Record(Option<Record>),
    /// Its account as it stands, asked for on an enable.
    Book(Book),
    /// A market event.
    Market(Envelope),
    /// One of its account's events.
    Account(Envelope),
    /// A signal's newest row.
    Signal(SignalRow),
    /// An instrument's terms, as galata-markets stated them at the start.
    Terms(Instrument, galata_wire::Instrument),
    /// Its timer.
    Timer,
    /// Placement confirmation unavailable. The runner ID remains outstanding.
    Uncertain(String),
    /// Executor reserved the cancellation in its account checkpoint.
    WithdrawalOwned(String),
    /// Executor no longer retries the cancellation. The order may still rest.
    WithdrawalReleased(String),
    /// galata-markets refused what was sent under this client id.
    Refused {
        /// The order's client id, or `cancel_all`.
        client_order_id: String,
        /// galata-markets' reason.
        reason: String,
    },
    /// **An option it asked to follow is followed** (`add-derive-algo-
    /// execution`): its market data and terms are handed from now on.
    Followed(Instrument),
    /// **What changed in one of its chains' listings**.
    Listing(crate::algo::ChainListing),
    /// **Its position set names `instrument` as resynced at `at_ms`**
    /// (`resync-algo-to-venue`). Every set names every resync, so this
    /// comes again with each: the core hands the algo each one once.
    Resynced {
        /// The instrument.
        instrument: Instrument,
        /// When it was last resynced, in ms.
        at_ms: u64,
    },
}

/// What the core asks of the runner.
#[derive(Debug, Clone, PartialEq)]
pub enum Out {
    /// Read the account's book and hand it back as [`Input::Book`].
    ReadBook,
    /// Hand this refusal back as [`Input::Refused`], sending nothing: an
    /// order or amendment outside the algo's scope.
    Refuse {
        /// The order's client id.
        client_order_id: String,
        /// Why.
        reason: String,
    },
    /// Send this, on this account, under this strategy.
    Send {
        /// The account.
        alias: String,
        /// The strategy, the record's.
        strategy: String,
        /// What to send.
        intent: Intent,
    },
    /// **Ask galata-markets to follow this option** for the algo, which one
    /// of its chains admits; hand back [`Input::Followed`], or a refusal
    /// under `follow:<venue>:<ticker>`.
    Follow(Instrument),
}

/// The id a follow's refusal is handed back under.
pub fn follow_id(instrument: &Instrument) -> String {
    format!("follow:{}:{}", instrument.venue, instrument.ticker)
}

/// How the algo stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Not enabled: handed nothing.
    Disabled,
    /// Enabled, its book asked for.
    Starting,
    /// Started and handed what it declared.
    Running,
}

/// **A callback panicked**: what it said.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the algo failed in {callback}: {message}")]
pub struct Failure {
    /// Which callback.
    pub callback: &'static str,
    /// The panic's message.
    pub message: String,
}

/// How many orders' instruments the core remembers, to check an amendment
/// against the scope; the oldest is forgotten first.
const REMEMBERED: usize = 4096;

/// **The core of one runner.**
pub struct Core {
    algo: Box<dyn Algo>,
    declared: Declared,
    scope: Scope,
    /// Each order's instrument, by client id, as placed in this run or found
    /// resting at a start: venue and ticker, or the ticker alone for a row
    /// from before paper rows stated their venue.
    placed: HashMap<String, (Option<String>, String)>,
    /// Each declared instrument's latest terms (design D1).
    terms: BTreeMap<Instrument, galata_wire::Instrument>,
    /// **Each declared instrument's funding as last stated**
    /// (`add-algo-market-helpers`): kept in every phase and whatever kinds
    /// the algo declared, as terms are; read, not handed.
    funding: BTreeMap<Instrument, crate::algo::StatedFunding>,
    /// Each instrument's newest touch, (bid, ask), from its quotes: the
    /// worst price a market order on a real account is sent at.
    touch: BTreeMap<Instrument, (galata_wire::Num, galata_wire::Num)>,
    /// **Each chain's options as last listed**, by `(venue, underlying)`.
    chain_options: BTreeMap<(String, String), Vec<crate::algo::ListedOption>>,
    placed_order: VecDeque<String>,
    registry: crate::managed::Registry,
    ids: Ids,
    record: Option<Record>,
    phase: Phase,
    /// Each signal row's key, its step ahead included, and the newest `asof`
    /// handed.
    handed: BTreeMap<SignalKey, i64>,
    /// Each declared counter's count since the run began.
    counts: BTreeMap<String, u64>,
    /// The record's param values at the algo's last start: what a param
    /// taken at start reads until the next.
    params_at_start: galata_wire::params::Values,
    /// Each instrument's last resync the algo has had: as its book stated
    /// at its last start, then each one handed since, in ms.
    resynced: BTreeMap<Instrument, u64>,
    /// The last reset handed to the algo: its instrument and the resync's
    /// time, in ms.
    last_reset: Option<(Instrument, u64)>,
    /// Its account as it stands: the book it started from, with each
    /// complete set handed since in its place. What a reset is handed.
    book: Book,
    // Outer None skips delivery. Inner None signals a successful empty read.
    pub(crate) recovery: Option<Option<galata_wire::execution::RecoveredControllers>>,
}

impl std::fmt::Debug for Core {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Core")
            .field("declared", &self.declared)
            .field("record", &self.record)
            .field("phase", &self.phase)
            .finish_non_exhaustive()
    }
}

impl Core {
    /// An algo, its run's ids, and its scope as its record gave it at the
    /// start: disabled until the record says otherwise.
    pub fn new(algo: Box<dyn Algo>, ids: Ids, scope: Scope) -> Core {
        let declared = algo.declare(&scope);
        let counts = declared.counters.iter().map(|c| (c.clone(), 0)).collect();
        Core {
            registry: Default::default(),
            algo,
            declared,
            scope,
            placed: HashMap::new(),
            terms: BTreeMap::new(),
            funding: BTreeMap::new(),
            touch: BTreeMap::new(),
            chain_options: BTreeMap::new(),
            placed_order: VecDeque::new(),
            ids,
            record: None,
            phase: Phase::Disabled,
            handed: BTreeMap::new(),
            counts,
            params_at_start: galata_wire::params::Values::new(),
            resynced: BTreeMap::new(),
            last_reset: None,
            book: Book::default(),
            recovery: None,
        }
    }

    /// The last reset handed to the algo: its instrument and the resync's
    /// time, in ms.
    pub fn last_reset(&self) -> Option<&(Instrument, u64)> {
        self.last_reset.as_ref()
    }

    /// Each counter the algo declared, with its count since the run began.
    pub fn counts(&self) -> &BTreeMap<String, u64> {
        &self.counts
    }

    /// The algo's own check of each order it tracks ([`Algo::checks`]).
    pub fn checks(&self) -> Vec<crate::tracked::Check> {
        self.algo.checks()
    }

    /// **Each declared param's value in use** (`add-algo-params`): for a param
    /// set per class or per instrument, its value for each class or instrument
    /// of the scope, keyed as the record keys it. What the report says the
    /// algo runs with.
    pub fn params_in_use(&self) -> galata_wire::params::Values {
        let params = crate::algo::Params {
            declared: &self.declared.params,
            live: self.record.as_ref().map(|r| &r.params),
            at_start: &self.params_at_start,
        };
        params.in_use(&self.scope)
    }

    /// Whether its record says paused.
    pub fn paused(&self) -> bool {
        self.record.as_ref().is_some_and(|r| r.paused)
    }

    /// Its scope, as at the start.
    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    /// What the algo declared.
    pub fn declared(&self) -> &Declared {
        &self.declared
    }

    /// How it stands.
    pub fn phase(&self) -> Phase {
        self.phase
    }

    /// Its run, as its ids carry it.
    pub fn run(&self) -> &str {
        self.ids.run()
    }

    /// Its record, as last handed.
    pub fn record(&self) -> Option<&Record> {
        self.record.as_ref()
    }

    /// **Hand the core one input at `now_micros`**: what to do, or the
    /// algo's failure.
    pub fn handle(&mut self, input: Input, now_micros: i64) -> Result<Vec<Out>, Failure> {
        // Terms are kept in every phase, whatever kinds the algo declared:
        // they are read when needed, not handed (design D1).
        if let Input::Market(envelope) = &input
            && let galata_wire::Event::Quote(q) = &envelope.event
            && let (Some(venue), Some(ticker), Some(bid), Some(ask)) =
                (envelope.venue(), envelope.ticker(), q.bid_px, q.ask_px)
            && bid > galata_wire::Num::ZERO
            && ask >= bid
        {
            self.touch
                .insert(Instrument::new(venue.as_str(), ticker.as_str()), (bid, ask));
        }
        if let Input::Market(envelope) = &input
            && let galata_wire::Event::Instrument(terms) = &envelope.event
            && let (Some(venue), Some(ticker)) = (envelope.venue(), envelope.ticker())
        {
            let key = Instrument::new(venue.as_str(), ticker.as_str());
            if self.declared.instruments.contains(&key) {
                self.terms.insert(key, terms.clone());
            }
        }
        // Funding likewise: followed for every declared instrument, so that
        // an algo reads it without having declared the kind. A statement
        // older than the one held (a walked history row, say) changes nothing.
        if let Input::Market(envelope) = &input
            && let galata_wire::Event::Funding(funding) = &envelope.event
            && let (Some(venue), Some(ticker)) = (envelope.venue(), envelope.ticker())
        {
            let key = Instrument::new(venue.as_str(), ticker.as_str());
            let stated_micros = envelope.at_micros.unwrap_or(envelope.recv_micros);
            if self.declared.instruments.contains(&key)
                && self
                    .funding
                    .get(&key)
                    .is_none_or(|held| stated_micros >= held.stated_micros)
            {
                self.funding.insert(
                    key,
                    crate::algo::StatedFunding {
                        rate: funding.rate,
                        stated_micros,
                        next_micros: funding.next_micros,
                    },
                );
            }
        }
        match input {
            // Kept in every phase, handed while running: a chain listed while
            // the algo is disabled is there for it to read once it starts.
            Input::Listing(listing) if self.phase != Phase::Running => {
                self.apply_listing(&listing);
                Ok(Vec::new())
            }
            // In every phase: what it follows stays followed across a disable.
            Input::Followed(instrument) => {
                if !self.declared.instruments.contains(&instrument) {
                    self.declared.instruments.push(instrument);
                }
                Ok(Vec::new())
            }
            Input::Terms(instrument, terms) => {
                if self.declared.instruments.contains(&instrument) {
                    self.terms.insert(instrument, terms);
                }
                Ok(Vec::new())
            }
            Input::Record(record) => {
                let enabled = record.as_ref().is_some_and(|r| r.enabled);
                self.record = record;
                match (self.phase, enabled) {
                    (Phase::Disabled, true) => {
                        self.phase = Phase::Starting;
                        Ok(vec![Out::ReadBook])
                    }
                    (Phase::Starting | Phase::Running, false) => {
                        self.phase = Phase::Disabled;
                        self.handed.clear();
                        Ok(Vec::new())
                    }
                    _ => Ok(Vec::new()),
                }
            }
            Input::Book(book) => {
                if self.phase != Phase::Starting {
                    return Ok(Vec::new());
                }
                self.registry = Default::default();
                self.phase = Phase::Running;
                self.params_at_start = self
                    .record
                    .as_ref()
                    .map(|r| r.params.clone())
                    .unwrap_or_default();
                for order in book.open_orders() {
                    if let Some(id) = &order.client_id {
                        self.remember(id, order.instrument_venue.clone(), &order.market);
                    }
                }
                // What was resynced before this start is in these positions.
                self.resynced = book.resynced.clone();
                self.book = book.clone();
                let recovery = self.recovery.take();
                self.call("on_start", now_micros, |algo, ctx| {
                    if let Some(snapshot) = recovery {
                        algo.on_recovered_controllers(snapshot.as_ref());
                    }
                    algo.on_start(ctx, &book)
                })
            }
            _ if self.phase != Phase::Running => Ok(Vec::new()),
            Input::Market(envelope) => {
                if !self.declared.wants(&envelope) {
                    return Ok(Vec::new());
                }
                self.call("on_market", now_micros, |algo, ctx| {
                    algo.on_market(ctx, &envelope)
                })
            }
            Input::Account(envelope) => {
                if let galata_wire::Event::StateSet(set) = &envelope.event {
                    self.book.sets.insert(set.kind, set.rows.clone());
                }
                self.registry.account(&envelope, now_micros);
                self.call("on_account", now_micros, |algo, ctx| {
                    algo.on_account(ctx, &envelope)
                })
            }
            Input::Signal(row) => {
                let key = (
                    row.signal.clone(),
                    row.horizon.clone(),
                    row.measure.clone(),
                    row.ticker_i.clone(),
                    row.ticker_j.clone(),
                    row.h,
                );
                if self
                    .handed
                    .get(&key)
                    .is_some_and(|asof| row.asof_micros <= *asof)
                {
                    return Ok(Vec::new());
                }
                self.handed.insert(key, row.asof_micros);
                self.call("on_signal", now_micros, |algo, ctx| {
                    algo.on_signal(ctx, &row)
                })
            }
            Input::Resynced { instrument, at_ms } => {
                if self
                    .resynced
                    .get(&instrument)
                    .is_some_and(|last| at_ms <= *last)
                {
                    return Ok(Vec::new());
                }
                self.resynced.insert(instrument.clone(), at_ms);
                self.last_reset = Some((instrument.clone(), at_ms));
                let book = self.book.clone();
                self.call("on_resync", now_micros, |algo, ctx| {
                    algo.on_resync(ctx, &instrument, &book)
                })
            }
            Input::Timer => self.call("on_timer", now_micros, |algo, ctx| algo.on_timer(ctx)),
            Input::Listing(listing) => {
                self.apply_listing(&listing);
                self.call("on_listing", now_micros, |algo, ctx| {
                    algo.on_listing(ctx, &listing)
                })
            }
            Input::WithdrawalOwned(id) => {
                self.registry.delegate(id);
                Ok(Vec::new())
            }
            Input::WithdrawalReleased(id) => {
                self.registry.reclaim(&id);
                Ok(Vec::new())
            }
            Input::Uncertain(id) => {
                self.call("on_uncertain", now_micros, |algo, _| algo.on_uncertain(&id))
            }
            Input::Refused {
                client_order_id,
                reason,
            } => self.call("on_refused", now_micros, |algo, ctx| {
                ctx.registry.refused(&client_order_id, now_micros);
                algo.on_refused(ctx, &client_order_id, &reason)
            }),
        }
    }

    /// Replace only the strategy object in a running core. The runner retains
    /// all managed orders, clocks, subscriptions and order ID allocation.
    pub fn restart_strategy(
        &mut self,
        replacement: Box<dyn Algo>,
        now: i64,
    ) -> Result<Vec<Out>, Failure> {
        if self.phase != Phase::Running
            || replacement.declare(&self.scope) != self.declared
            || replacement.reads_recovered_controllers() != self.algo.reads_recovered_controllers()
        {
            return Err(Failure {
                callback: "restart",
                message: "inactive core or incompatible declaration".into(),
            });
        }
        let book = self.book.clone();
        let original = std::mem::replace(&mut self.algo, replacement);
        let saved = self.registry.clone();
        let mut sends = false;
        let mut result = self.call("on_start", now, |algo, ctx| {
            algo.on_start(ctx, &book);
            sends = !ctx.intents.is_empty();
            ctx.intents.clear();
        });
        if sends {
            result = Err(Failure {
                callback: "restart",
                message: "a reconnect cannot initiate order changes".into(),
            });
        }
        if result.is_err() {
            self.algo = original;
            self.registry = saved;
        }
        result
    }

    /// Catch callback failures and bind effects to the account and strategy.
    fn call(
        &mut self,
        callback: &'static str,
        now_micros: i64,
        f: impl FnOnce(&mut dyn Algo, &mut Ctx),
    ) -> Result<Vec<Out>, Failure> {
        let mut ctx = Ctx {
            registry: &mut self.registry,
            now_micros,
            ids: &mut self.ids,
            intents: Vec::new(),
            follows: Vec::new(),
            chain_options: &self.chain_options,
            terms: &self.terms,
            declared: &self.declared.instruments,
            funding: &self.funding,
            limits: self.record.as_ref().and_then(|r| r.limits.as_ref()),
            paused: self.record.as_ref().is_some_and(|r| r.paused),
            counts: &mut self.counts,
            scope: &self.scope,
            params: crate::algo::Params {
                declared: &self.declared.params,
                live: self.record.as_ref().map(|r| &r.params),
                at_start: &self.params_at_start,
            },
        };
        let algo = &mut *self.algo;
        catch_unwind(AssertUnwindSafe(|| f(algo, &mut ctx))).map_err(|panic| Failure {
            callback,
            message: panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "a panic with no message".into()),
        })?;
        let Some(record) = self.record.clone() else {
            return Ok(Vec::new());
        };
        let mut outs = Vec::new();
        for instrument in ctx.follows {
            let admitted = self
                .scope
                .chains()
                .iter()
                .any(|c| c.admits(&instrument.venue, &instrument.ticker, now_micros));
            if admitted {
                outs.push(Out::Follow(instrument));
            } else {
                outs.push(Out::Refuse {
                    client_order_id: follow_id(&instrument),
                    reason: format!(
                        "out_of_scope: {}:{} is no option the algo's chains admit",
                        instrument.venue, instrument.ticker
                    ),
                });
            }
        }
        for mut intent in ctx.intents {
            if record.venue != galata_broker::PAPER_VENUE {
                self.priced_for_the_venue(&mut intent);
            }
            if let Some(reason) = self.out_of_scope(&intent, now_micros) {
                let client_order_id = match &intent {
                    Intent::Place {
                        client_order_id, ..
                    }
                    | Intent::Amend {
                        client_order_id, ..
                    } => client_order_id.clone(),
                    _ => unreachable!("only a placement or amendment is out of scope"),
                };
                outs.push(Out::Refuse {
                    client_order_id,
                    reason,
                });
                continue;
            }
            if let Intent::Place {
                client_order_id,
                order,
            } = &intent
            {
                let (venue, ticker) = (
                    order.instrument.venue.clone(),
                    order.instrument.ticker.clone(),
                );
                self.remember(client_order_id, Some(venue), &ticker);
            }
            outs.push(Out::Send {
                alias: record.alias.clone(),
                strategy: record.strategy.clone(),
                intent,
            });
        }
        Ok(outs)
    }

    /// **A market order on a real account, sent as the venue takes it**: a
    /// limit at its worst price, immediate or cancel, [`MARKET_REACH`]
    /// through its instrument's newest touch and rounded outward to a valid
    /// price. galata-markets refuses a real market order that names no worst
    /// price; on 2026-12-03 every stop-loss an algo sent was refused so, and
    /// the position it closed stayed open. With no touch or terms yet it is left
    /// as it is, and refused as before.
    fn priced_for_the_venue(&self, intent: &mut Intent) {
        let Intent::Place { order, .. } = intent else {
            return;
        };
        if order.pricing != crate::algo::Pricing::Market {
            return;
        }
        let (Some((bid, ask)), Some(terms)) = (
            self.touch.get(&order.instrument),
            self.terms.get(&order.instrument),
        ) else {
            return;
        };
        let reach = market_reach();
        let worst = match order.side {
            galata_wire::Side::Bid => {
                valid_price(terms, *ask * (galata_wire::Num::ONE + reach), true)
            }
            galata_wire::Side::Ask => {
                valid_price(terms, *bid * (galata_wire::Num::ONE - reach), false)
            }
        };
        if let Some(worst) = worst {
            order.pricing = crate::algo::Pricing::Limit(worst);
            order.time_in_force = crate::algo::TimeInForce::Ioc;
        }
    }

    /// A chain's listing applied to what the core holds of it.
    fn apply_listing(&mut self, listing: &crate::algo::ChainListing) {
        let held = self
            .chain_options
            .entry((listing.venue.clone(), listing.underlying.clone()))
            .or_default();
        held.retain(|o| !listing.delisted.contains(&o.ticker));
        for option in &listing.listed {
            if !held.iter().any(|o| o.ticker == option.ticker) {
                held.push(option.clone());
            }
        }
        held.sort_by(|a, b| a.ticker.cmp(&b.ticker));
    }

    /// **Why an intent is outside the scope**, where it is (design D6): a
    /// placement by venue and ticker; an amendment by its order's, where the
    /// core knows it (by ticker alone for a resting row that states no
    /// venue), and left to galata-markets for one it never saw. A cancel
    /// never is.
    fn out_of_scope(&self, intent: &Intent, now_micros: i64) -> Option<String> {
        let refusal =
            |what: String| Some(format!("out_of_scope: {what} is not in the algo's scope"));
        match intent {
            Intent::Place { order, .. } => {
                let i = &order.instrument;
                (!self.scope.admits(&i.venue, &i.ticker, now_micros))
                    .then(|| format!("{}:{}", i.venue, i.ticker))
                    .and_then(refusal)
            }
            Intent::Amend {
                client_order_id, ..
            } => match self.placed.get(client_order_id) {
                Some((Some(venue), ticker)) if !self.scope.admits(venue, ticker, now_micros) => {
                    refusal(format!("{venue}:{ticker}"))
                }
                Some((None, ticker)) if !self.scope.has_ticker(ticker) => refusal(ticker.clone()),
                _ => None,
            },
            Intent::Cancel { .. } | Intent::CancelAll => None,
        }
    }

    /// Remember an order's instrument, forgetting the oldest past
    /// [`REMEMBERED`].
    fn remember(&mut self, id: &str, venue: Option<String>, ticker: &str) {
        if self
            .placed
            .insert(id.to_string(), (venue, ticker.to_string()))
            .is_none()
        {
            self.placed_order.push_back(id.to_string());
            if self.placed_order.len() > REMEMBERED
                && let Some(oldest) = self.placed_order.pop_front()
            {
                self.placed.remove(&oldest);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::{Instrument, Order};
    use galata_wire::{Event, Kind, Num, Quote, Ticker, Venue};
    use std::str::FromStr;
    use std::sync::{Arc, Mutex};

    /// What a test algo saw, shared with the test.
    #[derive(Default)]
    struct Seen {
        started: Vec<usize>,
        market: Vec<String>,
        signals: Vec<i64>,
        refused: Vec<String>,
        /// Each account event and each reset, in the order handed.
        account: Vec<String>,
    }

    /// Places a limit on every quote, under whatever strategy it is told.
    struct Probe {
        seen: Arc<Mutex<Seen>>,
        strategy: Option<String>,
        panic_on_quote: bool,
    }

    impl Algo for Probe {
        fn declare(&self, _scope: &Scope) -> Declared {
            Declared::market([Instrument::new("hyperliquid", "BTC")], [Kind::Quotes])
        }
        fn on_start(&mut self, _ctx: &mut Ctx, book: &Book) {
            self.seen
                .lock()
                .unwrap()
                .started
                .push(book.positions().len());
        }
        fn on_market(&mut self, ctx: &mut Ctx, envelope: &Envelope) {
            if self.panic_on_quote {
                panic!("a bug in the algo");
            }
            self.seen
                .lock()
                .unwrap()
                .market
                .push(envelope.ticker().unwrap().as_str().into());
            let mut order = Order::limit_buy("hyperliquid", "BTC", n("0.01"), n("900"));
            order.strategy = self.strategy.clone();
            ctx.place(order);
        }
        fn on_signal(&mut self, _ctx: &mut Ctx, row: &SignalRow) {
            self.seen.lock().unwrap().signals.push(row.asof_micros);
        }
        fn on_refused(&mut self, _ctx: &mut Ctx, id: &str, reason: &str) {
            self.seen
                .lock()
                .unwrap()
                .refused
                .push(format!("{id}: {reason}"));
        }
        fn on_account(&mut self, _ctx: &mut Ctx, envelope: &Envelope) {
            if let Event::StateSet(set) = &envelope.event {
                let seen = format!("positions:{}", set.rows.len());
                self.seen.lock().unwrap().account.push(seen);
            }
        }
        fn on_resync(&mut self, _ctx: &mut Ctx, instrument: &Instrument, book: &Book) {
            let seen = format!("reset:{}:{}", instrument.ticker, book.positions().len());
            self.seen.lock().unwrap().account.push(seen);
        }
    }

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }

    fn quote(venue: &str, ticker: &str) -> Envelope {
        Envelope::new(
            Venue::new(venue).unwrap(),
            Ticker::new(ticker).unwrap(),
            Some(1),
            1,
            Event::Quote(Quote {
                bid_px: Some(n("1000")),
                ask_px: Some(n("1001")),
                bid_sz: None,
                ask_sz: None,
                bid_spread: None,
                ask_spread: None,
            }),
        )
    }

    fn terms(lot: &str) -> galata_wire::Instrument {
        serde_json::from_value(serde_json::json!({
            "tick_size": "1", "lot_size": lot, "min_size": lot, "contract_type": "perp",
            "base": "BTC", "quote": "USDC", "hours": "24/7", "active": true,
            "observed_at": 1,
        }))
        .unwrap()
    }

    /// Sends a market sell and a market buy of BTC on each quote.
    struct Closer;

    impl Algo for Closer {
        fn declare(&self, scope: &Scope) -> Declared {
            Declared::market(scope.instruments(), [galata_wire::Kind::Quotes])
        }
        fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
        fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
            ctx.place(crate::algo::Order::market_sell(
                "hyperliquid",
                "BTC",
                n("0.01"),
            ));
            ctx.place(crate::algo::Order::market_buy(
                "hyperliquid",
                "BTC",
                n("0.01"),
            ));
        }
    }

    /// The pricing and time in force of each order a quote made it send.
    fn sent_on_quote(record: Record) -> Vec<(crate::algo::Pricing, crate::algo::TimeInForce)> {
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Closer), ids, btc());
        core.handle(
            Input::Terms(Instrument::new("hyperliquid", "BTC"), terms("0.001")),
            0,
        )
        .unwrap();
        core.handle(Input::Record(Some(record)), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap()
            .into_iter()
            .filter_map(|out| match out {
                Out::Send {
                    intent: Intent::Place { order, .. },
                    ..
                } => Some((order.pricing, order.time_in_force)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_real_market_order_is_sent_as_a_limit_ioc_through_the_touch() {
        // 2026-12-03: an algo's stop-losses, market orders, were refused on a
        // real account for naming no worst price.
        use crate::algo::{Pricing, TimeInForce};
        let real: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s1", "enabled": true,
            "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
            "limits": {"order_usd": "15", "instrument_usd": "60", "gross_usd": "200"}
        }))
        .unwrap();
        // The touch is 1000 / 1001: a sell at 1000 x 0.995 = 995, a buy at
        // 1001 x 1.005 = 1006.005, rounded outward to the whole tick, 1007.
        assert_eq!(
            sent_on_quote(real),
            vec![
                (Pricing::Limit(n("995")), TimeInForce::Ioc),
                (Pricing::Limit(n("1007")), TimeInForce::Ioc),
            ]
        );
        // On paper a market order stays one: paper fills it at the touch.
        assert_eq!(
            sent_on_quote(record(true)),
            vec![
                (Pricing::Market, TimeInForce::Ioc),
                (Pricing::Market, TimeInForce::Ioc),
            ]
        );
    }

    /// Records the BTC size step it reads on each quote.
    struct Reader {
        steps: Arc<Mutex<Vec<Option<Num>>>>,
    }

    impl Algo for Reader {
        fn declare(&self, scope: &Scope) -> Declared {
            Declared::market(scope.instruments(), [Kind::Quotes])
        }
        fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
        fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
            let step = ctx.terms("hyperliquid", "BTC").map(|t| t.lot_size);
            self.steps.lock().unwrap().push(step);
            assert!(ctx.terms("hyperliquid", "ETH").is_none(), "undeclared");
        }
    }

    #[test]
    fn terms_are_kept_in_every_phase_and_replaced_by_newer_ones() {
        let steps = Arc::new(Mutex::new(Vec::new()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(
            Box::new(Reader {
                steps: steps.clone(),
            }),
            ids,
            btc(),
        );
        // Handed while disabled, from galata-markets at the start.
        core.handle(
            Input::Terms(Instrument::new("hyperliquid", "BTC"), terms("0.001")),
            0,
        )
        .unwrap();
        core.handle(
            Input::Terms(Instrument::new("hyperliquid", "ETH"), terms("1")),
            0,
        )
        .unwrap();
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap();
        // A newer instrument message over the market window replaces them,
        // though the algo declared quotes alone.
        let newer = Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(2),
            2,
            Event::Instrument(terms("0.01")),
        );
        assert!(core.handle(Input::Market(newer), 0).unwrap().is_empty());
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap();
        assert_eq!(
            *steps.lock().unwrap(),
            vec![Some(n("0.001")), Some(n("0.01"))]
        );
    }

    /// What an algo reads of its costs on each quote, and each market event
    /// it was handed, by kind.
    #[derive(Default)]
    struct CostsSeen {
        fees: Vec<Option<crate::costs::FeeRule>>,
        undeclared_fees: Vec<Option<crate::costs::FeeRule>>,
        funding: Vec<Option<crate::costs::Funding>>,
        handed: Vec<Kind>,
    }

    /// Declares quotes alone of its scope, and reads its first instrument's
    /// fees and funding on each.
    struct Costs(Arc<Mutex<CostsSeen>>);

    impl Algo for Costs {
        fn declare(&self, scope: &Scope) -> Declared {
            Declared::market(scope.instruments(), [Kind::Quotes])
        }
        fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
        fn on_market(&mut self, ctx: &mut Ctx, envelope: &Envelope) {
            let (venue, ticker) = (
                envelope.venue().unwrap().as_str().to_string(),
                envelope.ticker().unwrap().as_str().to_string(),
            );
            let mut seen = self.0.lock().unwrap();
            seen.handed.push(envelope.kind());
            seen.fees.push(ctx.fees(&venue, &ticker));
            seen.undeclared_fees.push(ctx.fees(&venue, "ETH"));
            seen.funding.push(ctx.funding(&venue, &ticker));
        }
    }

    /// A funding message as capture normalises one: the rate, no payment
    /// time, at the venue's time where it states one.
    fn funding(venue: &str, ticker: &str, rate: &str, at: Option<i64>, recv: i64) -> Input {
        Input::Market(Envelope::new(
            Venue::new(venue).unwrap(),
            Ticker::new(ticker).unwrap(),
            at,
            recv,
            Event::Funding(galata_wire::Funding {
                rate: n(rate),
                next_micros: None,
                premium: None,
            }),
        ))
    }

    fn costs_of(venue: &str, ticker: &str) -> (Core, Arc<Mutex<CostsSeen>>) {
        let seen = Arc::new(Mutex::new(CostsSeen::default()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let scope = Scope::new([Instrument::new(venue, ticker)]);
        let mut core = Core::new(Box::new(Costs(seen.clone())), ids, scope);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        (core, seen)
    }

    const HOUR: i64 = 3_600_000_000;

    #[test]
    fn a_declared_instruments_fee_rule_is_read_and_an_undeclared_ones_is_not() {
        let (mut core, seen) = costs_of("hyperliquid", "BTC");
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 1)
            .unwrap();
        let seen = seen.lock().unwrap();
        // The venue's base maker and taker rates, named as the base rule.
        let rule = seen.fees[0].expect("a declared perpetual has its venue's rule");
        assert_eq!(
            (rule.fees.taker, rule.fees.maker, rule.name),
            (n("0.00045"), n("0.00015"), "base")
        );
        // An instrument outside what it declared reads none.
        assert_eq!(seen.undeclared_fees[0], None);
    }

    #[test]
    fn a_venue_with_no_fee_rule_reads_none_and_the_runner_runs_on() {
        let (mut core, seen) = costs_of("elsewhere", "BTC");
        let outs = core.handle(Input::Market(quote("elsewhere", "BTC")), 1);
        assert!(outs.is_ok(), "no failure for want of a rule");
        assert_eq!(seen.lock().unwrap().fees, vec![None]);
        assert_eq!(core.phase(), Phase::Running);
    }

    #[test]
    fn funding_is_read_without_declaring_it_and_no_funding_event_is_handed() {
        let (mut core, seen) = costs_of("hyperliquid", "BTC");
        // Before the first: none.
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 10)
            .unwrap();
        // The venue states the perpetual's funding, half an hour into hour 5.
        let stated = 5 * HOUR + HOUR / 2;
        let handed = core
            .handle(
                funding("hyperliquid", "BTC", "0.0000125", None, stated),
                stated,
            )
            .unwrap();
        assert!(handed.is_empty());
        core.handle(Input::Market(quote("hyperliquid", "BTC")), stated + 1)
            .unwrap();
        let seen = seen.lock().unwrap();
        // It declared quotes alone: the funding event never reached on_market.
        assert_eq!(seen.handed, vec![Kind::Quotes, Kind::Quotes]);
        assert_eq!(seen.funding[0], None);
        assert_eq!(
            seen.funding[1],
            Some(crate::costs::Funding {
                rate: n("0.0000125"),
                interval_micros: HOUR,
                // Paid on the hour: the end of the hour now running.
                next_micros: Some(6 * HOUR),
                stated_micros: stated,
            })
        );
    }

    #[test]
    fn funding_stated_while_disabled_is_there_at_the_start() {
        let seen = Arc::new(Mutex::new(CostsSeen::default()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Costs(seen.clone())), ids, btc());
        core.handle(funding("hyperliquid", "BTC", "0.00001", None, 7), 7)
            .unwrap();
        core.handle(Input::Record(Some(record(true))), 8).unwrap();
        core.handle(Input::Book(Book::default()), 8).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 9)
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().funding[0].map(|f| f.rate),
            Some(n("0.00001"))
        );
    }

    #[test]
    fn a_venue_that_settles_continuously_states_a_rate_and_no_payment_time() {
        let (mut core, seen) = costs_of("derive-xyz", "BTC-PERP");
        // Derive's ticker carries the venue's own time.
        core.handle(
            funding(
                "derive-xyz",
                "BTC-PERP",
                "0.00002",
                Some(HOUR + 5),
                HOUR + 9,
            ),
            HOUR + 9,
        )
        .unwrap();
        core.handle(Input::Market(quote("derive-xyz", "BTC-PERP")), HOUR + 10)
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().funding[0],
            Some(crate::costs::Funding {
                rate: n("0.00002"),
                interval_micros: HOUR,
                next_micros: None,
                stated_micros: HOUR + 5,
            })
        );
    }

    #[test]
    fn a_newer_statement_replaces_the_rate_and_an_older_one_does_not() {
        let (mut core, seen) = costs_of("hyperliquid", "BTC");
        core.handle(funding("hyperliquid", "BTC", "0.00001", None, HOUR), HOUR)
            .unwrap();
        core.handle(
            funding("hyperliquid", "BTC", "0.00003", None, 2 * HOUR),
            2 * HOUR,
        )
        .unwrap();
        // A row of walked history, about an hour long past, received now.
        core.handle(
            funding(
                "hyperliquid",
                "BTC",
                "0.00009",
                Some(HOUR / 2),
                2 * HOUR + 1,
            ),
            2 * HOUR + 1,
        )
        .unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 2 * HOUR + 2)
            .unwrap();
        let read = seen.lock().unwrap().funding[0].unwrap();
        assert_eq!((read.rate, read.stated_micros), (n("0.00003"), 2 * HOUR));
        // The payment now due is the next hour's.
        assert_eq!(read.next_micros, Some(3 * HOUR));
    }

    #[test]
    fn a_venue_with_no_funding_rule_reads_none() {
        let (mut core, seen) = costs_of("elsewhere", "BTC");
        core.handle(funding("elsewhere", "BTC", "0.00001", None, 5), 5)
            .unwrap();
        core.handle(Input::Market(quote("elsewhere", "BTC")), 6)
            .unwrap();
        assert_eq!(seen.lock().unwrap().funding, vec![None]);
    }

    fn record(enabled: bool) -> Record {
        Record {
            strategy: "s1".into(),
            venue: "paper".into(),
            alias: "p1".into(),
            scope: btc(),
            limits: None,
            enabled,
            paused: false,
            params: Default::default(),
        }
    }

    /// Counts each quote under `quotes`, and under a name it never declared
    /// when told to; says whether it read itself as paused.
    struct Counts {
        undeclared: bool,
        paused: Arc<Mutex<Vec<bool>>>,
    }

    impl Algo for Counts {
        fn declare(&self, scope: &Scope) -> Declared {
            Declared::market(scope.instruments(), [Kind::Quotes]).with_counters(["stops", "stops"])
        }
        fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
        fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
            self.paused.lock().unwrap().push(ctx.paused());
            ctx.count(if self.undeclared { "trims" } else { "stops" });
        }
    }

    fn counting(undeclared: bool) -> (Core, Arc<Mutex<Vec<bool>>>) {
        let paused = Arc::new(Mutex::new(Vec::new()));
        let algo = Counts {
            undeclared,
            paused: paused.clone(),
        };
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(algo), ids, btc());
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        (core, paused)
    }

    #[test]
    fn a_declared_counter_starts_at_zero_and_counts_what_the_algo_adds() {
        let (mut core, _) = counting(false);
        assert_eq!(
            core.counts().iter().collect::<Vec<_>>(),
            vec![(&"stops".to_string(), &0)],
            "declared twice, kept once, from zero"
        );
        for _ in 0..2 {
            core.handle(Input::Market(quote("hyperliquid", "BTC")), 1)
                .unwrap();
        }
        assert_eq!(core.counts()["stops"], 2);
    }

    #[test]
    fn an_algo_that_declares_no_counter_has_none() {
        let (core, _) = core(None, false);
        assert!(core.counts().is_empty());
    }

    #[test]
    fn adding_to_an_undeclared_counter_is_the_algos_failure() {
        let (mut core, _) = counting(true);
        let failure = core
            .handle(Input::Market(quote("hyperliquid", "BTC")), 1)
            .unwrap_err();
        assert_eq!(failure.callback, "on_market");
        assert!(failure.message.contains("trims"), "{failure}");
        assert_eq!(core.counts()["stops"], 0);
    }

    #[test]
    fn a_pause_and_a_resume_reach_the_algo_without_a_restart() {
        let (mut core, seen) = counting(false);
        let run = core.run().to_string();
        let mut paused = record(true);
        paused.paused = true;
        for record in [record(true), paused, record(true)] {
            assert!(
                core.handle(Input::Record(Some(record)), 1)
                    .unwrap()
                    .is_empty(),
                "a pause asks nothing of the runner"
            );
            core.handle(Input::Market(quote("hyperliquid", "BTC")), 1)
                .unwrap();
        }
        assert_eq!(*seen.lock().unwrap(), vec![false, true, false]);
        assert_eq!(core.phase(), Phase::Running);
        assert_eq!(core.run(), run, "the same run throughout");
    }

    #[test]
    fn a_record_from_before_pauses_reads_as_not_paused() {
        let record: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "alias": "p1", "enabled": true
        }))
        .unwrap();
        assert!(!record.paused);
        let paused: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "alias": "p1", "enabled": true, "paused": true
        }))
        .unwrap();
        assert!(paused.paused);
    }

    #[test]
    fn an_algo_reads_its_records_limits_and_paper_has_none() {
        use crate::algo::{Algo, Limits};
        use std::sync::{Arc, Mutex};
        /// Says what limits it was handed at its start.
        struct Reads(Arc<Mutex<Vec<Option<Limits>>>>);
        impl Algo for Reads {
            fn declare(&self, scope: &Scope) -> Declared {
                Declared::market(scope.instruments(), [])
            }
            fn on_start(&mut self, ctx: &mut Ctx, _book: &Book) {
                self.0.lock().unwrap().push(ctx.limits().copied());
            }
        }
        let seen = Arc::new(Mutex::new(Vec::new()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Reads(seen.clone())), ids, btc());
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        // Disabled, moved to a real account, and enabled again: a record
        // changes only while disabled. Its limits as galata-markets keeps
        // them, decimal strings.
        core.handle(Input::Record(Some(record(false))), 1).unwrap();
        let real: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s1", "enabled": true,
            "limits": {"order_usd": "15", "instrument_usd": "60", "gross_usd": "120"}
        }))
        .unwrap();
        core.handle(Input::Record(Some(real)), 1).unwrap();
        core.handle(Input::Book(Book::default()), 1).unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0], None, "paper");
        let limits = seen.last().copied().flatten().expect("the real record's");
        assert_eq!(limits.order_usd, "15".parse().unwrap());
        assert_eq!(limits.instrument_usd, "60".parse().unwrap());
        assert_eq!(limits.gross_usd, "120".parse().unwrap());
    }

    #[test]
    fn a_chain_in_a_record_admits_its_options_by_their_expiry_day() {
        // 2026-12-09 12:00 UTC.
        let now = 1_796_817_600_000_000;
        let record: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "venue": "derive-xyz", "alias": "purse_s4", "enabled": true,
            "scope": [
                {"venue": "derive-xyz", "chain": "BTC", "max_days": 30, "class": "crypto"},
                {"venue": "derive-xyz", "ticker": "BTC-PERP"}
            ]
        }))
        .unwrap();
        let scope = &record.scope;
        assert_eq!(scope.chains().len(), 1);
        assert_eq!(
            scope.instruments(),
            [Instrument::new("derive-xyz", "BTC-PERP")]
        );
        assert!(scope.admits("derive-xyz", "BTC-PERP", now));
        assert!(
            scope.admits("derive-xyz", "BTC-20261225-60000-P", now),
            "16 days out"
        );
        assert!(
            scope.admits("derive-xyz", "BTC-20261209-90000-C", now),
            "today's"
        );
        assert!(
            !scope.admits("derive-xyz", "BTC-20261208-90000-C", now),
            "yesterday's"
        );
        assert!(
            !scope.admits("derive-xyz", "BTC-20270326-60000-C", now),
            "past 30 days"
        );
        assert!(
            !scope.admits("derive-xyz", "ETH-20261225-1500-C", now),
            "another underlying"
        );
        assert!(
            !scope.admits("hyperliquid", "BTC-20261225-60000-P", now),
            "another venue"
        );
        assert_eq!(
            scope.class("derive-xyz", "BTC-20261225-60000-P"),
            Some("crypto")
        );
        assert_eq!(scope.class("derive-xyz", "BTC-PERP"), None);
        assert!(scope.has_ticker("BTC-20261225-60000-P"));
        assert!(!scope.is_empty());
    }

    /// What a [`Follower`] was handed: market tickers, refusals, and how many
    /// options its chain held when it started.
    type Handed = Arc<Mutex<(Vec<String>, Vec<String>, usize)>>;

    /// Follows the options it is told to on start, and says what it is handed.
    struct Follower {
        follow: Vec<&'static str>,
        seen: Handed,
    }
    impl crate::algo::Algo for Follower {
        fn declare(&self, scope: &Scope) -> Declared {
            Declared::market(scope.instruments(), [Kind::Quotes])
        }
        fn on_start(&mut self, ctx: &mut Ctx, _book: &Book) {
            // What its chain listed while it was disabled, readable now.
            self.seen.lock().unwrap().2 = ctx.chain_options("derive-xyz", "BTC").len();
            for t in &self.follow {
                ctx.follow(Instrument::new("derive-xyz", t));
            }
        }
        fn on_market(&mut self, _ctx: &mut Ctx, e: &Envelope) {
            let t = e
                .ticker()
                .map(|t| t.as_str().to_string())
                .unwrap_or_default();
            self.seen.lock().unwrap().0.push(t);
        }
        fn on_refused(&mut self, _ctx: &mut Ctx, id: &str, _why: &str) {
            self.seen.lock().unwrap().1.push(id.to_string());
        }
    }

    #[test]
    fn a_chain_option_is_followed_then_handed_and_another_refused() {
        use std::sync::{Arc, Mutex};
        // 2026-12-09 12:00 UTC.
        let now = 1_796_817_600_000_000;
        let scope = Scope::new([Instrument::new("derive-xyz", "BTC-PERP")]).with_chain(
            crate::algo::Chain {
                venue: "derive-xyz".into(),
                underlying: "BTC".into(),
                max_days: 30,
                class: None,
            },
        );
        let seen = Arc::new(Mutex::new((Vec::new(), Vec::new(), 0)));
        let mut core = Core::new(
            Box::new(Follower {
                follow: vec!["BTC-20261225-60000-P", "BTC-20270326-60000-C"],
                seen: seen.clone(),
            }),
            Ids::new("f1", 1).unwrap(),
            scope.clone(),
        );
        // Listed while disabled: kept, not handed.
        let listed = crate::algo::ChainListing {
            venue: "derive-xyz".into(),
            underlying: "BTC".into(),
            listed: vec![crate::algo::ListedOption {
                ticker: "BTC-20261225-60000-P".into(),
                strike: "60000".into(),
                expiry_micros: 1_798_185_600_000_000,
                right: "put".into(),
            }],
            delisted: Vec::new(),
        };
        assert!(core.handle(Input::Listing(listed), now).unwrap().is_empty());
        let mut record = record(true);
        record.venue = "derive-xyz".into();
        record.scope = scope;
        assert_eq!(
            core.handle(Input::Record(Some(record)), now).unwrap(),
            vec![Out::ReadBook]
        );
        let outs = core.handle(Input::Book(Book::default()), now).unwrap();
        assert_eq!(
            seen.lock().unwrap().2,
            1,
            "the chain's listing, read on start"
        );
        assert_eq!(
            outs[0],
            Out::Follow(Instrument::new("derive-xyz", "BTC-20261225-60000-P"))
        );
        assert!(
            matches!(&outs[1], Out::Refuse { client_order_id, reason }
                if client_order_id == "follow:derive-xyz:BTC-20270326-60000-C"
                    && reason.contains("out_of_scope")),
            "{outs:?}"
        );
        // Not handed before it is followed; handed after.
        let put = quote("derive-xyz", "BTC-20261225-60000-P");
        core.handle(Input::Market(put.clone()), now).unwrap();
        assert!(seen.lock().unwrap().0.is_empty());
        core.handle(
            Input::Followed(Instrument::new("derive-xyz", "BTC-20261225-60000-P")),
            now,
        )
        .unwrap();
        core.handle(Input::Market(put), now).unwrap();
        assert_eq!(seen.lock().unwrap().0, ["BTC-20261225-60000-P"]);
    }

    #[test]
    fn a_chains_changes_are_what_it_lists_and_no_longer_lists() {
        use crate::algo::ListedOption;
        let option = |t: &str| ListedOption {
            ticker: t.into(),
            strike: "1".into(),
            expiry_micros: 1,
            right: "call".into(),
        };
        let key = ("derive-xyz".to_string(), "BTC".to_string());
        let empty = BTreeMap::new();
        let first = BTreeMap::from([(key.clone(), vec![option("A"), option("B")])]);
        let changes = crate::run::listing_changes(&empty, &first);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].listed.len(), 2, "a first reading lists all");
        assert!(crate::run::listing_changes(&first, &first).is_empty());
        let next = BTreeMap::from([(key, vec![option("B"), option("C")])]);
        let changes = crate::run::listing_changes(&first, &next);
        assert_eq!(changes[0].listed, [option("C")]);
        assert_eq!(changes[0].delisted, ["A"]);
    }

    #[test]
    fn an_option_names_its_expiry_day() {
        use crate::algo::option_expiry_day;
        // 2026-12-25 00:00 UTC; Derive's BTC options expire at 08:00.
        assert_eq!(
            option_expiry_day("BTC-20261225-60000-P"),
            Some(("BTC", 1_798_156_800_000_000))
        );
        assert_eq!(
            option_expiry_day("WTI-20240229-82_75-C"),
            Some(("WTI", 1_709_164_800_000_000)),
            "a leap day"
        );
        assert_eq!(option_expiry_day("BTC-PERP"), None);
    }

    #[test]
    fn a_scope_states_each_entrys_class_and_one_from_before_states_none() {
        use crate::algo::Algo;
        use std::sync::{Arc, Mutex};
        let old: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "alias": "p1", "enabled": true,
            "scope": [{"venue": "hyperliquid", "ticker": "BTC"}]
        }))
        .unwrap();
        assert_eq!(old.scope.class("hyperliquid", "BTC"), None);
        let classed: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "alias": "p1", "enabled": true,
            "scope": [
                {"venue": "hyperliquid", "ticker": "BTC", "class": "crypto"},
                {"venue": "hyperliquid", "ticker": "xyz:GOLD", "dex": "xyz", "class": "commodities"},
                {"venue": "hyperliquid", "ticker": "ETH"}
            ]
        }))
        .unwrap();
        assert_eq!(classed.scope.class("hyperliquid", "BTC"), Some("crypto"));
        assert_eq!(
            classed.scope.class("hyperliquid", "xyz:GOLD"),
            Some("commodities")
        );
        assert_eq!(classed.scope.class("hyperliquid", "ETH"), None);
        assert_ne!(old.scope, classed.scope, "a class is part of the scope");

        /// Says the class it reads for each instrument of its scope.
        struct Reads(Arc<Mutex<Vec<Option<String>>>>);
        impl Algo for Reads {
            fn declare(&self, scope: &Scope) -> Declared {
                Declared::market(scope.instruments(), [])
            }
            fn on_start(&mut self, ctx: &mut Ctx, _book: &Book) {
                for ticker in ["BTC", "ETH"] {
                    let class = ctx.class("hyperliquid", ticker).map(str::to_string);
                    self.0.lock().unwrap().push(class);
                }
            }
        }
        let seen = Arc::new(Mutex::new(Vec::new()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Reads(seen.clone())), ids, classed.scope.clone());
        core.handle(Input::Record(Some(classed)), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        assert_eq!(*seen.lock().unwrap(), [Some("crypto".to_string()), None]);
    }

    #[test]
    fn a_live_param_follows_the_record_and_one_taken_at_start_waits_for_the_next_start() {
        use crate::algo::Algo;
        use galata_wire::params::{ParamSpec, Riskier, Typed};
        use std::sync::{Arc, Mutex};
        /// Says, on each quote, what its two params read.
        struct Reads(Arc<Mutex<Vec<(Typed, Typed)>>>);
        impl Algo for Reads {
            fn declare(&self, scope: &Scope) -> Declared {
                Declared::market(scope.instruments(), [galata_wire::Kind::Quotes]).with_params([
                    ParamSpec::int("stop_levels", 3)
                        .range("2", "6")
                        .riskier(Riskier::Higher),
                    ParamSpec::decimal("widen", "0").range("0", "1").at_start(),
                ])
            }
            fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
            fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
                let read = (ctx.param("stop_levels"), ctx.param("widen"));
                self.0.lock().unwrap().push(read);
            }
        }
        let with = |enabled: bool, params: serde_json::Value| -> Record {
            serde_json::from_value(serde_json::json!({
                "strategy": "s1", "alias": "p1", "enabled": enabled, "params": params
            }))
            .unwrap()
        };
        let seen = Arc::new(Mutex::new(Vec::new()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Reads(seen.clone())), ids, btc());
        core.handle(Input::Record(Some(with(true, serde_json::json!({})))), 0)
            .unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 1)
            .unwrap();
        // Both changed while running: the live one is read at once, the one
        // taken at start is not.
        let changed = serde_json::json!({"stop_levels": 2, "widen": "0.3"});
        core.handle(Input::Record(Some(with(true, changed.clone()))), 2)
            .unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 3)
            .unwrap();
        // A disable and an enable is a new start: now it is.
        core.handle(Input::Record(Some(with(false, changed.clone()))), 4)
            .unwrap();
        core.handle(Input::Record(Some(with(true, changed))), 5)
            .unwrap();
        core.handle(Input::Book(Book::default()), 5).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 6)
            .unwrap();
        // A value outside its range is not used: the default is.
        let outside = serde_json::json!({"stop_levels": 9, "widen": "0.3"});
        core.handle(Input::Record(Some(with(true, outside))), 7)
            .unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 8)
            .unwrap();
        let n = |s: &str| Typed::Num(s.parse().unwrap());
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (Typed::Int(3), n("0")),
                (Typed::Int(2), n("0")),
                (Typed::Int(2), n("0.3")),
                (Typed::Int(3), n("0.3")),
            ]
        );
        let in_use = core.params_in_use();
        assert_eq!(in_use["stop_levels"], serde_json::json!(3));
        assert_eq!(in_use["widen"], serde_json::json!("0.3"));
    }

    #[test]
    fn a_param_set_per_class_reads_each_instruments_class() {
        use crate::algo::Algo;
        use galata_wire::params::{ParamSpec, Per, Typed};
        use std::sync::{Arc, Mutex};
        /// Says, at its start, what `budget` reads for BTC and for GOLD.
        struct Reads(Arc<Mutex<Vec<Typed>>>);
        impl Algo for Reads {
            fn declare(&self, scope: &Scope) -> Declared {
                Declared::market(scope.instruments(), [])
                    .with_params([ParamSpec::usd("budget", "100").per(Per::Class)])
            }
            fn on_start(&mut self, ctx: &mut Ctx, _book: &Book) {
                for ticker in ["BTC", "xyz:GOLD"] {
                    let read = ctx.param_for("budget", "hyperliquid", ticker);
                    self.0.lock().unwrap().push(read);
                }
            }
        }
        let record: Record = serde_json::from_value(serde_json::json!({
            "strategy": "s1", "alias": "p1", "enabled": true,
            "scope": [
                {"venue": "hyperliquid", "ticker": "BTC", "class": "crypto"},
                {"venue": "hyperliquid", "ticker": "xyz:GOLD", "class": "commodities"}
            ],
            "params": {"budget": {"commodities": "40"}}
        }))
        .unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Reads(seen.clone())), ids, record.scope.clone());
        core.handle(Input::Record(Some(record)), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        let n = |s: &str| Typed::Num(s.parse().unwrap());
        assert_eq!(*seen.lock().unwrap(), [n("100"), n("40")]);
        assert_eq!(
            core.params_in_use()["budget"],
            serde_json::json!({"commodities": "40", "crypto": "100"})
        );
    }

    #[test]
    fn a_lowered_class_figure_reaches_the_algo_in_its_next_callback() {
        use crate::algo::{Algo, Limits};
        use std::sync::{Arc, Mutex};
        /// The limits in force for BTC and for GOLD, as one quote read them.
        type Read = (Option<Limits>, Option<Limits>);
        /// Says, on each quote, the limits in force for BTC and for GOLD.
        struct Reads(Arc<Mutex<Vec<Read>>>);
        impl Algo for Reads {
            fn declare(&self, scope: &Scope) -> Declared {
                Declared::market(scope.instruments(), [galata_wire::Kind::Quotes])
            }
            fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
            fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
                let read = (
                    ctx.limits_for("hyperliquid", "BTC"),
                    ctx.limits_for("hyperliquid", "xyz:GOLD"),
                );
                self.0.lock().unwrap().push(read);
            }
        }
        let with = |classes: serde_json::Value| -> Record {
            serde_json::from_value(serde_json::json!({
                "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s9", "enabled": true,
                "scope": [
                    {"venue": "hyperliquid", "ticker": "BTC", "class": "crypto"},
                    {"venue": "hyperliquid", "ticker": "xyz:GOLD", "class": "commodities"}
                ],
                "limits": {
                    "order_usd": "10", "instrument_usd": "50", "gross_usd": "300",
                    "classes": classes
                }
            }))
            .unwrap()
        };
        let before = with(serde_json::json!({}));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Reads(seen.clone())), ids, before.scope.clone());
        core.handle(Input::Record(Some(before)), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 1)
            .unwrap();
        let lowered = with(serde_json::json!({"commodities": {"instrument_usd": "30"}}));
        core.handle(Input::Record(Some(lowered)), 2).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 3)
            .unwrap();
        let limits = |order: &str, instrument: &str| {
            Some(Limits {
                order_usd: n(order),
                instrument_usd: n(instrument),
                gross_usd: n("300"),
            })
        };
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (limits("10", "50"), limits("10", "50")),
                (limits("10", "50"), limits("10", "30")),
            ]
        );
    }

    #[test]
    fn strategy_replacement_observes_the_existing_quote_once() {
        use crate::{managed::Handle, slot::Want};
        struct Maker(Option<Handle>, Arc<Mutex<Vec<String>>>);
        impl Algo for Maker {
            fn declare(&self, _: &Scope) -> Declared {
                Declared::market([Instrument::new("hyperliquid", "BTC")], [Kind::Quotes])
            }
            fn on_start(&mut self, ctx: &mut Ctx, _: &Book) {
                let key = ctx.managed_quote(
                    &Instrument::new("hyperliquid", "BTC"),
                    galata_wire::Side::Bid,
                    Default::default(),
                );
                self.0 = Some(key);
                if let Some(order) = key.resting(ctx, galata_wire::Side::Bid) {
                    self.1.lock().unwrap().push(order.id().into());
                }
            }
            fn on_market(&mut self, ctx: &mut Ctx, _: &Envelope) {
                self.0.unwrap().quote(
                    ctx,
                    galata_wire::Side::Bid,
                    Some(Want::at(n("1000"), n("1"))),
                    None,
                    Num::ZERO,
                    None,
                );
            }
        }
        let observed = Arc::new(Mutex::new(Vec::new()));
        let make = || Box::new(Maker(None, observed.clone()));
        let mut core = Core::new(
            make(),
            Ids::new("a1", 1_795_900_000_000_000).unwrap(),
            btc(),
        );
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(
            Input::Terms(Instrument::new("hyperliquid", "BTC"), terms("0.01")),
            0,
        )
        .unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        let tick = || Input::Market(quote("hyperliquid", "BTC"));
        let first = core.handle(tick(), 1).unwrap();
        let [
            Out::Send {
                intent: Intent::Place {
                    client_order_id, ..
                },
                ..
            },
        ] = first.as_slice()
        else {
            panic!("{first:?}")
        };
        struct Other;
        impl Algo for Other {
            fn declare(&self, _: &Scope) -> Declared {
                Declared::default()
            }
            fn on_start(&mut self, _: &mut Ctx, _: &Book) {
                unreachable!()
            }
        }
        assert!(core.restart_strategy(Box::new(Other), 2).is_err());
        assert!(core.restart_strategy(make(), 2).unwrap().is_empty());
        assert_eq!(
            observed.lock().unwrap().as_slice(),
            std::slice::from_ref(client_order_id)
        );
        assert!(core.handle(tick(), 3).unwrap().is_empty());
        core.handle(Input::WithdrawalOwned("another".into()), 4)
            .unwrap();
        let cancel = core.handle(tick(), 31_000_000).unwrap();
        assert!(
            matches!(&cancel[..],[Out::Send{intent:Intent::Cancel{client_order_id:id},..}] if id==client_order_id)
        );
        core.handle(Input::WithdrawalOwned(client_order_id.clone()), 32_000_000)
            .unwrap();
        core.restart_strategy(make(), 33_000_000).unwrap();
        for at in [65_000_000, 100_000_000, 135_000_000] {
            assert!(core.handle(tick(), at).unwrap().is_empty());
        }
        assert!(core.registry.owned(client_order_id));
        // Given back: the order is still held, and its cancel goes out again.
        core.handle(
            Input::WithdrawalReleased(client_order_id.clone()),
            135_500_000,
        )
        .unwrap();
        core.handle(
            Input::WithdrawalReleased(client_order_id.clone()),
            135_550_000,
        )
        .unwrap();
        assert!(!core.registry.owned(client_order_id));
        let again = core.handle(tick(), 135_600_000).unwrap();
        assert!(
            matches!(&again[..],[Out::Send{intent:Intent::Cancel{client_order_id:id},..}] if id==client_order_id)
        );
        core.handle(Input::WithdrawalOwned(client_order_id.clone()), 135_700_000)
            .unwrap();
        core.handle(
            Input::Refused {
                client_order_id: client_order_id.clone(),
                reason: "cancel refused".into(),
            },
            136_000_000,
        )
        .unwrap();
        assert!(!core.registry.owned(client_order_id));
    }

    fn btc() -> Scope {
        Scope::new([Instrument::new("hyperliquid", "BTC")])
    }

    fn core(strategy: Option<&str>, panic_on_quote: bool) -> (Core, Arc<Mutex<Seen>>) {
        core_in(strategy, panic_on_quote, btc())
    }

    fn core_in(
        strategy: Option<&str>,
        panic_on_quote: bool,
        scope: Scope,
    ) -> (Core, Arc<Mutex<Seen>>) {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let probe = Probe {
            seen: seen.clone(),
            strategy: strategy.map(str::to_string),
            panic_on_quote,
        };
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        (Core::new(Box::new(probe), ids, scope), seen)
    }

    fn signal(asof: i64) -> SignalRow {
        SignalRow {
            signal: "varcov".into(),
            horizon: "1d".into(),
            measure: "correlation".into(),
            ticker_i: "BTC".into(),
            ticker_j: Some("ETH".into()),
            h: None,
            target_micros: None,
            value: Some(0.5),
            absent: None,
            asof_micros: asof,
            computed_micros: asof + 1,
            run_id: "r".into(),
        }
    }

    #[test]
    fn started_while_disabled_it_is_handed_nothing_until_enabled() {
        let (mut core, seen) = core(None, false);
        assert!(
            core.handle(Input::Record(Some(record(false))), 0)
                .unwrap()
                .is_empty()
        );
        let out = core
            .handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap();
        assert!(out.is_empty(), "nothing sent while disabled");
        assert!(seen.lock().unwrap().market.is_empty(), "nothing handed");
        assert_eq!(core.phase(), Phase::Disabled);

        // Enabled: the book is asked for, then the algo is started with it.
        let out = core.handle(Input::Record(Some(record(true))), 0).unwrap();
        assert_eq!(out, vec![Out::ReadBook]);
        assert!(
            core.handle(Input::Market(quote("hyperliquid", "BTC")), 0)
                .unwrap()
                .is_empty(),
            "nothing handed before it is started"
        );
        core.handle(Input::Book(Book::default()), 0).unwrap();
        assert_eq!(seen.lock().unwrap().started, vec![0]);
        assert_eq!(core.phase(), Phase::Running);
        let out = core
            .handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap();
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn disabled_while_running_it_is_handed_nothing_and_sends_nothing() {
        let (mut core, seen) = core(None, false);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap();
        core.handle(Input::Record(Some(record(false))), 0).unwrap();
        assert_eq!(core.phase(), Phase::Disabled);
        assert!(
            core.handle(Input::Market(quote("hyperliquid", "BTC")), 0)
                .unwrap()
                .is_empty()
        );
        assert!(core.handle(Input::Timer, 0).unwrap().is_empty());
        assert_eq!(seen.lock().unwrap().market.len(), 1, "only the one before");
        // A deleted record is a disable too.
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Record(None), 0).unwrap();
        assert_eq!(core.phase(), Phase::Disabled);
    }

    #[test]
    fn undeclared_instruments_and_kinds_are_not_handed() {
        let (mut core, seen) = core(None, false);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Market(quote("hyperliquid", "ETH")), 0)
            .unwrap();
        core.handle(Input::Market(quote("derive-xyz", "BTC")), 0)
            .unwrap();
        let mut trade = quote("hyperliquid", "BTC");
        trade.event = Event::Mark(galata_wire::Mark::default());
        core.handle(Input::Market(trade), 0).unwrap();
        assert!(
            seen.lock().unwrap().market.is_empty(),
            "ETH, Derive's BTC and a mark"
        );
    }

    #[test]
    fn an_order_outside_the_scope_is_refused_and_not_sent() {
        // Scope HYPE; the probe reads BTC besides and places on BTC.
        let hype = Scope::new([Instrument::new("hyperliquid", "HYPE")]);
        let (mut core, _) = core_in(None, false, hype);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        let out = core
            .handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap();
        let [Out::Refuse { reason, .. }] = &out[..] else {
            panic!("refused, nothing sent: {out:?}");
        };
        assert!(
            reason.contains("out_of_scope") && reason.contains("hyperliquid:BTC"),
            "{reason}"
        );
    }

    #[test]
    fn an_amendment_is_checked_by_its_orders_instrument() {
        let (mut core, _) = core_in(
            None,
            false,
            Scope::new([Instrument::new("hyperliquid", "HYPE")]),
        );
        core.remember("placed-btc", Some("hyperliquid".into()), "BTC");
        core.remember("placed-hype", Some("hyperliquid".into()), "HYPE");
        core.remember("resting-hype", Some("hyperliquid".into()), "HYPE");
        core.remember("resting-elsewhere", Some("derive-xyz".into()), "HYPE");
        core.remember("older-hype", None, "HYPE");
        let amend = |id: &str| Intent::Amend {
            client_order_id: id.into(),
            price: Some(n("1")),
            size: None,
        };
        assert!(core.out_of_scope(&amend("placed-btc"), 0).is_some());
        assert!(core.out_of_scope(&amend("placed-hype"), 0).is_none());
        assert!(core.out_of_scope(&amend("resting-hype"), 0).is_none());
        assert!(
            core.out_of_scope(&amend("resting-elsewhere"), 0).is_some(),
            "its ticker in scope on another venue only"
        );
        assert!(
            core.out_of_scope(&amend("older-hype"), 0).is_none(),
            "an older row, by ticker alone"
        );
        assert!(
            core.out_of_scope(&amend("never-seen"), 0).is_none(),
            "galata-markets decides"
        );
        assert!(
            core.out_of_scope(
                &Intent::Cancel {
                    client_order_id: "placed-btc".into()
                },
                0
            )
            .is_none()
        );
    }

    #[test]
    fn every_order_is_stamped_with_the_records_strategy_and_account() {
        let (mut core, _) = core(Some("manual"), false);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        let out = core
            .handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap();
        let Out::Send {
            alias,
            strategy,
            intent,
        } = &out[0]
        else {
            panic!("{out:?}");
        };
        assert_eq!(alias, "p1");
        assert_eq!(strategy, "s1", "the record's, not the algo's `manual`");
        let Intent::Place {
            client_order_id, ..
        } = intent
        else {
            panic!("{intent:?}");
        };
        assert!(client_order_id.starts_with("a1-"), "{client_order_id}");
    }

    #[test]
    fn a_signal_is_handed_once_per_new_asof() {
        let (mut core, seen) = core(None, false);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(Input::Signal(signal(100)), 0).unwrap();
        core.handle(Input::Signal(signal(100)), 0).unwrap();
        core.handle(Input::Signal(signal(90)), 0).unwrap();
        core.handle(Input::Signal(signal(200)), 0).unwrap();
        assert_eq!(seen.lock().unwrap().signals, vec![100, 200]);
    }

    #[test]
    fn each_step_of_a_forecast_is_handed_once() {
        let (mut core, seen) = core(None, false);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        let step = |h: i64| SignalRow {
            signal: "jump_risk".into(),
            horizon: "1h".into(),
            measure: "p_jump".into(),
            ticker_j: None,
            h: Some(h),
            target_micros: Some(100 + h * 3_600_000_000),
            ..signal(100)
        };
        for _ in 0..2 {
            for h in 1..=72 {
                core.handle(Input::Signal(step(h)), 0).unwrap();
            }
        }
        assert_eq!(
            seen.lock().unwrap().signals,
            vec![100; 72],
            "72 steps, once each"
        );
        core.handle(Input::Signal(signal(100)), 0).unwrap();
        core.handle(Input::Signal(signal(100)), 0).unwrap();
        assert_eq!(
            seen.lock().unwrap().signals.len(),
            73,
            "a stepless row once"
        );
    }

    #[test]
    fn a_row_without_a_step_reads_as_none() {
        let row: SignalRow = serde_json::from_value(serde_json::json!({
            "signal": "realvol", "horizon": "1d", "measure": "sigma_1d",
            "ticker_i": "HYPE", "ticker_j": null, "value": 0.045, "absent": null,
            "asof_micros": 1, "computed_micros": 2, "run_id": "r"
        }))
        .unwrap();
        assert_eq!((row.h, row.target_micros), (None, None));
        let row: SignalRow = serde_json::from_value(serde_json::json!({
            "signal": "jump_risk", "horizon": "1h", "measure": "p_jump",
            "ticker_i": "BTC", "ticker_j": null, "h": 3, "target_micros": 30,
            "value": 0.1, "absent": null, "asof_micros": 1, "computed_micros": 2,
            "run_id": "r"
        }))
        .unwrap();
        assert_eq!((row.h, row.target_micros), (Some(3), Some(30)));
    }

    #[test]
    fn a_refusal_is_handed_to_the_algo() {
        let (mut core, seen) = core(None, false);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        core.handle(
            Input::Refused {
                client_order_id: "a1-x-1".into(),
                reason: "rate_limited".into(),
            },
            0,
        )
        .unwrap();
        assert_eq!(seen.lock().unwrap().refused, vec!["a1-x-1: rate_limited"]);
    }

    #[test]
    fn a_panic_is_a_failure_and_sends_nothing() {
        let (mut core, _) = core(None, true);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        let failure = core
            .handle(Input::Market(quote("hyperliquid", "BTC")), 0)
            .unwrap_err();
        assert_eq!(failure.callback, "on_market");
        assert!(failure.message.contains("a bug in the algo"), "{failure}");
    }

    // --- A resynced instrument (`resync-algo-to-venue`).

    fn gold() -> Instrument {
        Instrument::new("hyperliquid", "GOLD")
    }

    /// Its strategy's position set on a real account, flat.
    fn flat_positions() -> Envelope {
        let set = galata_wire::exec::window::Positions {
            as_of_ms: 1,
            positions: Vec::new(),
            resynced: Default::default(),
        };
        crate::real::positions("hyperliquid", "acct_s1", &set).unwrap()
    }

    /// A core started from a book whose positions state `resynced`.
    fn running_from(resynced: &[(Instrument, u64)]) -> (Core, Arc<Mutex<Seen>>) {
        let (mut core, seen) = core(None, false);
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        let book = Book {
            resynced: resynced.iter().cloned().collect(),
            ..Book::default()
        };
        core.handle(Input::Book(book), 0).unwrap();
        (core, seen)
    }

    fn resynced(at_ms: u64) -> Input {
        Input::Resynced {
            instrument: gold(),
            at_ms,
        }
    }

    #[test]
    fn a_resync_while_running_is_handed_after_its_position_set_and_once() {
        let (mut core, seen) = running_from(&[]);
        core.handle(Input::Account(flat_positions()), 5).unwrap();
        let out = core.handle(resynced(700), 5).unwrap();
        assert!(
            out.is_empty(),
            "the runner sends and cancels nothing of its own"
        );
        assert_eq!(
            seen.lock().unwrap().account,
            ["positions:0", "reset:GOLD:0"]
        );
        assert_eq!(core.last_reset(), Some(&(gold(), 700)));
        // Every later set names the same resync: it is handed no more.
        core.handle(Input::Account(flat_positions()), 6).unwrap();
        core.handle(resynced(700), 6).unwrap();
        assert_eq!(
            seen.lock().unwrap().account,
            ["positions:0", "reset:GOLD:0", "positions:0"]
        );
        // A newer one is.
        core.handle(resynced(701), 7).unwrap();
        assert_eq!(seen.lock().unwrap().account.last().unwrap(), "reset:GOLD:0");
        assert_eq!(core.last_reset(), Some(&(gold(), 701)));
    }

    #[test]
    fn a_resync_from_before_the_start_is_in_the_books_positions_and_hands_no_reset() {
        let (mut core, seen) = running_from(&[(gold(), 700)]);
        core.handle(resynced(700), 5).unwrap();
        assert!(seen.lock().unwrap().account.is_empty());
        assert_eq!(core.last_reset(), None);
        core.handle(resynced(900), 6).unwrap();
        assert_eq!(seen.lock().unwrap().account, ["reset:GOLD:0"]);
    }

    #[test]
    fn a_disabled_algo_is_handed_no_reset_and_starts_from_its_book() {
        let (mut core, seen) = core(None, false);
        core.handle(Input::Record(Some(record(false))), 0).unwrap();
        core.handle(resynced(700), 1).unwrap();
        assert!(seen.lock().unwrap().account.is_empty());
        // Enabled: the book it starts from holds that resync already.
        core.handle(Input::Record(Some(record(true))), 2).unwrap();
        let book = Book {
            resynced: [(gold(), 700)].into_iter().collect(),
            ..Book::default()
        };
        core.handle(Input::Book(book), 2).unwrap();
        core.handle(resynced(700), 3).unwrap();
        assert!(seen.lock().unwrap().account.is_empty());
        // Disabled again and enabled later: what was handed before does not
        // outlive the start.
        core.handle(resynced(800), 4).unwrap();
        core.handle(Input::Record(Some(record(false))), 5).unwrap();
        core.handle(Input::Record(Some(record(true))), 6).unwrap();
        core.handle(Input::Book(Book::default()), 6).unwrap();
        core.handle(resynced(800), 7).unwrap();
        assert_eq!(
            seen.lock().unwrap().account,
            ["reset:GOLD:0", "reset:GOLD:0"]
        );
    }

    #[test]
    fn an_algo_that_handles_no_reset_runs_on_with_no_failure() {
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut core = Core::new(Box::new(Closer), ids, btc());
        core.handle(Input::Record(Some(record(true))), 0).unwrap();
        core.handle(Input::Book(Book::default()), 0).unwrap();
        let out = core.handle(resynced(700), 1).expect("no failure");
        assert!(out.is_empty());
        assert_eq!(core.phase(), Phase::Running);
    }
}
