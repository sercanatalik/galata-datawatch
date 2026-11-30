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

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use galata_wire::Envelope;
use serde::Deserialize;

use crate::algo::{Algo, Book, Ctx, Declared, Intent, SignalRow};
use crate::ids::Ids;

/// An algo's record, as much of it as the runner reads: never the digest.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Record {
    /// The strategy every order is placed under.
    pub strategy: String,
    /// Its paper account.
    pub alias: String,
    /// Whether it may trade.
    pub enabled: bool,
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
    /// Its timer.
    Timer,
    /// galata-markets refused what was sent under this client id.
    Refused {
        /// The order's client id, or `cancel_all`.
        client_order_id: String,
        /// galata-markets' reason.
        reason: String,
    },
}

/// What the core asks of the runner.
#[derive(Debug, Clone, PartialEq)]
pub enum Out {
    /// Read the account's book and hand it back as [`Input::Book`].
    ReadBook,
    /// Send this, on this account, under this strategy.
    Send {
        /// The account.
        alias: String,
        /// The strategy, the record's.
        strategy: String,
        /// What to send.
        intent: Intent,
    },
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

/// **The core of one runner.**
pub struct Core {
    algo: Box<dyn Algo>,
    declared: Declared,
    ids: Ids,
    record: Option<Record>,
    phase: Phase,
    /// Each signal row's key and the newest `asof` handed.
    handed: BTreeMap<(String, String, String, String, Option<String>), i64>,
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
    /// An algo, its run's ids, and its record as read at the start: disabled
    /// until the record says otherwise.
    pub fn new(algo: Box<dyn Algo>, ids: Ids) -> Core {
        let declared = algo.declare();
        Core {
            algo,
            declared,
            ids,
            record: None,
            phase: Phase::Disabled,
            handed: BTreeMap::new(),
        }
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
        match input {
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
                self.phase = Phase::Running;
                self.call("on_start", now_micros, |algo, ctx| {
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
            Input::Account(envelope) => self.call("on_account", now_micros, |algo, ctx| {
                algo.on_account(ctx, &envelope)
            }),
            Input::Signal(row) => {
                let key = (
                    row.signal.clone(),
                    row.horizon.clone(),
                    row.measure.clone(),
                    row.ticker_i.clone(),
                    row.ticker_j.clone(),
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
            Input::Timer => self.call("on_timer", now_micros, |algo, ctx| algo.on_timer(ctx)),
            Input::Refused {
                client_order_id,
                reason,
            } => self.call("on_refused", now_micros, |algo, ctx| {
                algo.on_refused(ctx, &client_order_id, &reason)
            }),
        }
    }

    /// Call the algo, catching a panic; what it asked to send, under the
    /// record's account and strategy.
    fn call(
        &mut self,
        callback: &'static str,
        now_micros: i64,
        f: impl FnOnce(&mut dyn Algo, &mut Ctx),
    ) -> Result<Vec<Out>, Failure> {
        let mut ctx = Ctx {
            now_micros,
            ids: &mut self.ids,
            intents: Vec::new(),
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
        let Some(record) = &self.record else {
            return Ok(Vec::new());
        };
        Ok(ctx
            .intents
            .into_iter()
            .map(|intent| Out::Send {
                alias: record.alias.clone(),
                strategy: record.strategy.clone(),
                intent,
            })
            .collect())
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
    }

    /// Places a limit on every quote, under whatever strategy it is told.
    struct Probe {
        seen: Arc<Mutex<Seen>>,
        strategy: Option<String>,
        panic_on_quote: bool,
    }

    impl Algo for Probe {
        fn declare(&self) -> Declared {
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

    fn record(enabled: bool) -> Record {
        Record {
            strategy: "s1".into(),
            alias: "p1".into(),
            enabled,
        }
    }

    fn core(strategy: Option<&str>, panic_on_quote: bool) -> (Core, Arc<Mutex<Seen>>) {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let probe = Probe {
            seen: seen.clone(),
            strategy: strategy.map(str::to_string),
            panic_on_quote,
        };
        let ids = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        (Core::new(Box::new(probe), ids), seen)
    }

    fn signal(asof: i64) -> SignalRow {
        SignalRow {
            signal: "varcov".into(),
            horizon: "1d".into(),
            measure: "correlation".into(),
            ticker_i: "BTC".into(),
            ticker_j: Some("ETH".into()),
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
}
