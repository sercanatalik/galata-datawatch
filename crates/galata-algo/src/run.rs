//! **One runner, hosting one algo**: its inputs into the core, one at a
//! time, and the core's sends out through galata-markets.
//!
//! ```text
//!   record watch --+
//!   market   ------+                     +--> galata-markets (orders)
//!   account  ------+--> one channel --> Core
//!   signals  ------+                     +--> the report
//!   timer    ------+
//! ```
//!
//! **A runner refuses to start** without its record, with a token
//! galata-markets refuses, or with a name no algo is registered under.
//! **A failing algo stops its runner alone**: nothing more is sent, the
//! failure is in the report, and the process exits so that its service
//! manager starts it again, with a new run.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use async_nats::jetstream;
use tokio::sync::mpsc;

use crate::algo::{Algo, Intent};
use crate::core::{Core, Input, Out, Phase, Record};
use crate::ids::Ids;
use crate::markets::{Answer, Markets};
use crate::report::{LastFailure, LastOrder, LastReset, Writer};

/// How often signals are asked for when the algo does not say.
pub const SIGNAL_EVERY: Duration = Duration::from_secs(60);

/// The first wait before an instrument's terms are read again, doubled after
/// each failure up to [`TERMS_RETRY_MAX`] (`retry-algo-terms`).
pub const TERMS_RETRY_FIRST: Duration = Duration::from_secs(15);

/// The longest wait between two reads of an instrument's terms.
pub const TERMS_RETRY_MAX: Duration = Duration::from_secs(300);

/// How often the chains' listings are read (`add-derive-algo-execution`):
/// often beside a listing's half-hour refresh, so an option past its horizon
/// is told within a minute.
pub const CHAINS_EVERY: Duration = Duration::from_secs(60);

type Make = Box<dyn Fn() -> Box<dyn Algo> + Send + Sync>;

/// **The algos a binary can run**, by name: the private repository's own.
#[derive(Default)]
pub struct Registry {
    algos: BTreeMap<String, Make>,
}

impl Registry {
    /// An empty registry.
    pub fn new() -> Registry {
        Registry::default()
    }

    /// Register an algo under `name`, made fresh by `make` for each run.
    pub fn register(
        mut self,
        name: &str,
        make: impl Fn() -> Box<dyn Algo> + Send + Sync + 'static,
    ) -> Registry {
        self.algos.insert(name.to_string(), Box::new(make));
        self
    }

    /// The names registered.
    pub fn names(&self) -> Vec<String> {
        self.algos.keys().cloned().collect()
    }

    fn make(&self, name: &str) -> Option<Box<dyn Algo>> {
        self.algos.get(name).map(|make| make())
    }
}

/// **What one runner is told.**
#[derive(Debug, Clone)]
pub struct Settings {
    /// The algo it hosts.
    pub name: String,
    /// galata-markets' address.
    pub markets_url: String,
    /// The algo's galata-markets token.
    pub token: String,
    /// The bus's address.
    pub broker_url: String,
    /// The `algos` identity's password.
    pub broker_password: String,
    /// The status folder, where its report goes; `None` writes none.
    pub status: Option<PathBuf>,
}

/// The variable an algo's token is handed in: `GALATA_MARKETS_TOKEN_ALGO_<NAME>`.
pub fn token_var(name: &str) -> String {
    format!(
        "GALATA_MARKETS_TOKEN_ALGO_{}",
        name.replace('-', "_").to_uppercase()
    )
}

/// **The private binary's `acct`**: `galata-algos --algo <name> --markets <url>`,
/// the bus's address and the status folder from the deployment's document,
/// the token and the bus password from the secrets handed on standard input.
pub fn main(registry: Registry) -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let settings = match settings_from_env() {
        Ok(settings) => settings,
        Err(why) => {
            eprintln!("galata-algo: {why}");
            return ExitCode::from(2);
        }
    };
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("galata-algo: no runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(registry, settings, stopped())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("galata-algo: {why}");
            ExitCode::FAILURE
        }
    }
}

fn arg(args: &[String], flag: &str) -> Option<String> {
    args.iter()
        .position(|a| a == flag)
        .and_then(|k| args.get(k + 1).cloned())
}

fn settings_from_env() -> Result<Settings, String> {
    use galata_datawatch::config::{ConfigSource, EnvSecrets, FileSource, SecretSource};
    let args: Vec<String> = std::env::args().collect();
    let usage =
        "usage: galata-algos --algo <name> --markets <url> [--broker <url>] [--status <dir>]";
    let name = arg(&args, "--algo").ok_or(usage)?;
    let markets_url = arg(&args, "--markets").ok_or(usage)?;
    let doc: Option<toml::Table> = FileSource::from_env("config/datawatch.toml")
        .and_then(|f| f.read())
        .ok()
        .and_then(|(text, _)| toml::from_str(&text).ok());
    let from_doc = |table: &str, key: &str| {
        doc.as_ref()
            .and_then(|d| d.get(table))
            .and_then(|t| t.get(key))
            .and_then(|v| v.as_str())
            .map(str::to_string)
    };
    let broker_url = arg(&args, "--broker")
        .or_else(|| from_doc("broker", "url"))
        .ok_or("no --broker, and the deployment's document declares no [broker] url")?;
    let status = arg(&args, "--status")
        .or_else(|| from_doc("paths", "status"))
        .map(PathBuf::from);
    let secret = |name: &str| {
        EnvSecrets
            .secret(name)
            .map(|s| s.expose().to_string())
            .map_err(|e| e.to_string())
    };
    Ok(Settings {
        token: secret(&token_var(&name))?,
        broker_password: secret(&galata_broker::password_var(galata_broker::GALATA_ALGOS))?,
        name,
        markets_url,
        broker_url,
        status,
    })
}

/// SIGTERM, as the service manager stops it, or SIGINT.
async fn stopped() {
    let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    else {
        let _ = tokio::signal::ctrl_c().await;
        return;
    };
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Disabled => "disabled",
        Phase::Starting => "starting",
        Phase::Running => "running",
    }
}

/// **Why a record change restarts the runner**, where it does: its paper
/// account moved, or its scope changed (`add-algo-scope`, design D7). Its
/// market window and account window are built once, from what it started on.
/// Or its strategy changed (`add-hyperliquid-algo-execution`): one run is
/// one strategy, so a real order's client id, which carries the run, names
/// the strategy it was placed under.
/// **Whether an algo's counters may be reported**: each name a galata token,
/// as the algo's own name is. One that is not refuses the start, naming it.
fn counters_ok(name: &str, counters: &[String]) -> Result<(), String> {
    for counter in counters {
        crate::ids::check(counter)
            .map_err(|e| format!("{name} declares a counter whose name is refused: {e}"))?;
    }
    Ok(())
}

/// **Whether an algo's params may be reported** (`add-algo-params`): a
/// declaration that contradicts itself, a name given twice or a default
/// outside its range, refuses the start, naming the param.
fn params_ok(name: &str, params: &[galata_wire::params::ParamSpec]) -> Result<(), String> {
    galata_wire::params::check_declaration(params)
        .map_err(|e| format!("{name} declares params that cannot be used: {e}"))
}

fn restart_for(
    name: &str,
    (venue, alias): (&str, &str),
    strategy: &str,
    scope: &crate::Scope,
    record: &Record,
) -> Option<String> {
    if record.venue != venue {
        return Some(format!(
            "the record of {name} moved to {}/{}: restarting to follow it",
            record.venue, record.alias
        ));
    }
    if record.strategy != strategy {
        return Some(format!(
            "the strategy of {name} changed to {}: restarting as a new run",
            record.strategy
        ));
    }
    if record.alias != alias {
        return Some(format!(
            "the record of {name} moved to paper/{}: restarting to follow it",
            record.alias
        ));
    }
    if &record.scope != scope {
        return Some(format!(
            "the scope of {name} changed: restarting to follow it"
        ));
    }
    None
}

/// **Run one algo until `stop`**, or until it fails.
pub async fn run(
    registry: Registry,
    settings: Settings,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    let name = settings.name.clone();
    crate::ids::check(&name).map_err(|e| e.to_string())?;
    let algo = registry.make(&name).ok_or_else(|| {
        format!(
            "no algo {name} is registered in this binary; it has {:?}",
            registry.names()
        )
    })?;
    let markets = Markets::new(&settings.markets_url, &settings.token)?;
    markets.check_token().await?;
    let bus = crate::bus::connect(&settings.broker_url, &settings.broker_password).await?;
    let js = jetstream::new(bus);
    let record = crate::bus::record(&js, &name)
        .await?
        .ok_or_else(|| format!("{name} has no record: the operator creates it first"))?;
    let alias = record.alias.clone();
    let venue = record.venue.clone();
    let strategy_at_start = record.strategy.clone();
    // On a real account its book is its strategy's window
    // (`add-hyperliquid-algo-execution`); on paper, its paper account.
    let real = (venue != galata_broker::PAPER_VENUE).then(|| crate::bus::RealAccount {
        venue: venue.clone(),
        alias: alias.clone(),
        strategy: strategy_at_start.clone(),
        name: name.clone(),
    });
    let scope = record.scope.clone();

    let ids = Ids::new(&name, now_micros()).map_err(|e| e.to_string())?;
    let read_recovery = real.is_some() && algo.reads_recovered_controllers();
    let mut core = Core::new(algo, ids, scope.clone());
    let declared = core.declared().clone();
    counters_ok(&name, &declared.counters)?;
    params_ok(&name, &declared.params)?;
    let mut report = Writer::new(settings.status.as_deref(), &name, core.run());
    report.update(|r| {
        r.counters = core.counts().clone();
        r.params = crate::report::Params {
            declared: declared.params.clone(),
            in_use: core.params_in_use(),
        };
    });
    tracing::info!(
        algo = name,
        run = core.run(),
        "started; disabled until its record says enabled"
    );

    let (tx, mut rx) = mpsc::channel::<Input>(4096);
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(crate::bus::watch_record(
        js.clone(),
        name.clone(),
        tx.clone(),
    ));
    // What it reads, widened by each option it follows
    // (`add-derive-algo-execution`): the market window's filters follow it.
    let mut reading = declared.clone();
    let (filters_tx, filters_rx) = tokio::sync::watch::channel(reading.market_filters());
    {
        let (js, tx) = (js.clone(), tx.clone());
        tasks.spawn(async move {
            if let Err(error) = crate::bus::market(js, filters_rx, tx).await {
                tracing::error!(%error, "the market window is not being read");
            }
        });
    }
    // Its chains' listings, read from galata-markets and handed as what
    // changed (`algo-runner`, "A chain's listings reach the algo without a
    // restart").
    if !scope.chains().is_empty() {
        let (markets, tx, name) = (markets.clone(), tx.clone(), name.clone());
        tasks.spawn(async move {
            let mut held: BTreeMap<(String, String), Vec<crate::algo::ListedOption>> =
                BTreeMap::new();
            let mut tick = tokio::time::interval(CHAINS_EVERY);
            loop {
                tick.tick().await;
                let now = match markets.chains(&name).await {
                    Ok(now) => now,
                    Err(error) => {
                        tracing::warn!(%error, "the chains' listings were not read");
                        continue;
                    }
                };
                for listing in listing_changes(&held, &now) {
                    if tx.send(Input::Listing(listing)).await.is_err() {
                        return;
                    }
                }
                held = now;
            }
        });
    }
    {
        let (js, tx, alias, real) = (js.clone(), tx.clone(), alias.clone(), real.clone());
        tasks.spawn(async move {
            let read = match real {
                Some(account) => crate::bus::real_account(js, account, tx).await,
                None => crate::bus::account(js, alias, tx).await,
            };
            if let Err(error) = read {
                tracing::error!(%error, "the account window is not being read");
            }
        });
    }
    if !declared.signals.is_empty() {
        let (markets, tx, asks) = (markets.clone(), tx.clone(), declared.signals.clone());
        let every = declared.signal_every.unwrap_or(SIGNAL_EVERY);
        tasks.spawn(async move {
            let mut tick = tokio::time::interval(every);
            loop {
                tick.tick().await;
                for ask in &asks {
                    match markets.signals(ask).await {
                        Ok(rows) => {
                            for row in rows {
                                if tx.send(Input::Signal(row)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error, signal = ask.signal, "signals not read")
                        }
                    }
                }
            }
        });
    }
    if let Some(every) = declared.timer {
        let tx = tx.clone();
        tasks.spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.tick().await;
            loop {
                tick.tick().await;
                if tx.send(Input::Timer).await.is_err() {
                    return;
                }
            }
        });
    }
    // Each declared instrument's terms, as galata-markets states them now
    // (`add-algo-instrument-terms`, design D2): the market window only carries the
    // ones capture publishes from here on.
    spawn_terms(&mut tasks, &markets, &tx, declared.instruments.clone());
    // Kept for what starts later: a followed option's terms.
    let later = tx.clone();
    drop(tx);

    let mut queue: VecDeque<Input> = VecDeque::new();
    let mut flush = tokio::time::interval(crate::report::EVERY);
    tokio::pin!(stop);
    let outcome = 'runner: loop {
        let input = match queue.pop_front() {
            Some(input) => input,
            None => tokio::select! {
                _ = &mut stop => break Ok(()),
                _ = flush.tick() => {
                    let _ = report.flush(now_micros(), false);
                    continue;
                }
                input = rx.recv() => match input {
                    Some(input) => input,
                    None => break Err("every input of the runner ended".to_string()),
                },
            },
        };
        let now = now_micros();
        if let Input::Record(Some(record)) = &input
            && let Some(why) =
                restart_for(&name, (&venue, &alias), &strategy_at_start, &scope, record)
        {
            break Err(why);
        }
        if let Input::Market(_) = &input {
            report.update(|r| r.last_market_micros = Some(now));
        }
        let outs = match core.handle(input, now) {
            Ok(outs) => outs,
            Err(failure) => {
                report.update(|r| {
                    r.last_failure = Some(LastFailure {
                        at_micros: now,
                        what: failure.to_string(),
                    })
                });
                break Err(failure.to_string());
            }
        };
        let checks = core.checks();
        report.update(|r| {
            r.checks = checks;
            r.enabled = core.record().is_some_and(|rec| rec.enabled);
            r.paused = core.paused();
            r.phase = phase_name(core.phase()).into();
            if r.counters != *core.counts() {
                r.counters = core.counts().clone();
            }
            let in_use = core.params_in_use();
            if r.params.in_use != in_use {
                r.params.in_use = in_use;
            }
            let reset = core.last_reset().map(|(instrument, at_ms)| LastReset {
                instrument: format!("{}:{}", instrument.venue, instrument.ticker),
                at_micros: i64::try_from(*at_ms)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1_000),
            });
            if r.last_reset != reset {
                r.last_reset = reset;
            }
        });
        for out in outs {
            match out {
                Out::ReadBook => match match &real {
                    Some(account) => crate::bus::real_book(&js, account).await,
                    None => crate::bus::book(&js, &alias).await,
                } {
                    Ok(book) => {
                        if read_recovery {
                            let snapshot = match markets.recovered_controllers(&venue, &alias).await
                            {
                                Ok(snapshot) => snapshot,
                                Err(error) => {
                                    break 'runner Err(format!(
                                        "controller recovery read failed: {error}"
                                    ));
                                }
                            };
                            if snapshot
                                .as_ref()
                                .is_some_and(|r| r.strategy != strategy_at_start)
                            {
                                break 'runner Err("controller recovery strategy changed".into());
                            }
                            core.recovery = Some(snapshot);
                        }
                        queue.push_back(Input::Book(book));
                    }
                    Err(error) => break_book(&mut report, now, &error),
                },
                Out::Follow(instrument) => {
                    match markets
                        .follow(&name, &instrument.venue, &instrument.ticker)
                        .await
                    {
                        Ok(()) => {
                            tracing::info!(
                                venue = instrument.venue,
                                ticker = instrument.ticker,
                                "followed"
                            );
                            if !reading.instruments.contains(&instrument) {
                                reading.instruments.push(instrument.clone());
                                let _ = filters_tx.send(reading.market_filters());
                                spawn_terms(&mut tasks, &markets, &later, vec![instrument.clone()]);
                            }
                            queue.push_back(Input::Followed(instrument));
                        }
                        Err(reason) => {
                            tracing::info!(
                                venue = instrument.venue,
                                ticker = instrument.ticker,
                                %reason,
                                "not followed"
                            );
                            queue.push_back(Input::Refused {
                                client_order_id: crate::core::follow_id(&instrument),
                                reason,
                            });
                        }
                    }
                }
                Out::Refuse {
                    client_order_id,
                    reason,
                } => {
                    tracing::info!(id = client_order_id, %reason, "not sent: out of scope");
                    report.update(|r| {
                        r.last_order = Some(LastOrder {
                            client_order_id: client_order_id.clone(),
                            status: "refused".into(),
                        })
                    });
                    queue.push_back(Input::Refused {
                        client_order_id,
                        reason,
                    });
                }
                Out::Send {
                    alias,
                    strategy,
                    intent,
                } => {
                    let id = match &intent {
                        Intent::Place {
                            client_order_id, ..
                        }
                        | Intent::Amend {
                            client_order_id, ..
                        }
                        | Intent::Cancel { client_order_id } => client_order_id.clone(),
                        Intent::CancelAll => "cancel_all".to_string(),
                    };
                    let status = match markets.send(&venue, &alias, &strategy, &intent).await {
                        Ok(Answer::Accepted { duplicate: false }) => "accepted".to_string(),
                        Ok(Answer::Accepted { duplicate: true }) => "repeat".to_string(),
                        Ok(Answer::Refused { reason, .. }) => {
                            queue.push_back(Input::Refused {
                                client_order_id: id.clone(),
                                reason,
                            });
                            "refused".to_string()
                        }
                        Err(error) => {
                            tracing::warn!(%error, id, "galata-markets did not answer");
                            queue.push_back(Input::Refused {
                                client_order_id: id.clone(),
                                reason: error,
                            });
                            "unanswered".to_string()
                        }
                    };
                    report.update(|r| {
                        r.last_order = Some(LastOrder {
                            client_order_id: id,
                            status,
                        })
                    });
                }
            }
        }
        let _ = report.flush(now, false);
    };
    tasks.abort_all();
    let failed = outcome.is_err();
    let _ = report.flush(now_micros(), failed);
    outcome
}

/// **Read instruments' terms in the background**, one at a time (galata-markets
/// answers this slowly, and reads at once time out together), each not read
/// read again until it is (`retry-algo-terms`): a slow answer never holds the
/// runner up.
fn spawn_terms(
    tasks: &mut tokio::task::JoinSet<()>,
    markets: &Markets,
    tx: &mpsc::Sender<Input>,
    instruments: Vec<crate::Instrument>,
) {
    let (markets, tx) = (markets.clone(), tx.clone());
    let mut left = instruments;
    tasks.spawn(async move {
        let mut wait = TERMS_RETRY_FIRST;
        while !left.is_empty() {
            let mut missed = Vec::new();
            for instrument in left {
                let why = match markets.terms(&instrument.venue, &instrument.ticker).await {
                    Ok(Some(terms)) => {
                        tracing::info!(
                            venue = instrument.venue,
                            ticker = instrument.ticker,
                            step = %terms.lot_size,
                            "terms read"
                        );
                        if tx.send(Input::Terms(instrument, terms)).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    Ok(None) => "galata-markets states no terms".to_string(),
                    Err(error) => error,
                };
                tracing::warn!(
                    venue = instrument.venue,
                    ticker = instrument.ticker,
                    error = why,
                    retry_in_s = wait.as_secs(),
                    "terms not read; read again, or they come with capture's next"
                );
                missed.push(instrument);
            }
            left = missed;
            if !left.is_empty() {
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(TERMS_RETRY_MAX);
            }
        }
    });
}

/// **What changed in each chain** between two readings: the options each now
/// admits that it did not, and those it no longer does. A chain read for the
/// first time lists every option; one with no change gives nothing.
pub fn listing_changes(
    before: &BTreeMap<(String, String), Vec<crate::algo::ListedOption>>,
    now: &BTreeMap<(String, String), Vec<crate::algo::ListedOption>>,
) -> Vec<crate::algo::ChainListing> {
    let none = Vec::new();
    let mut out = Vec::new();
    let keys: std::collections::BTreeSet<&(String, String)> =
        before.keys().chain(now.keys()).collect();
    for key in keys {
        let was = before.get(key).unwrap_or(&none);
        let is = now.get(key).unwrap_or(&none);
        let listed: Vec<crate::algo::ListedOption> = is
            .iter()
            .filter(|o| !was.iter().any(|w| w.ticker == o.ticker))
            .cloned()
            .collect();
        let delisted: Vec<String> = was
            .iter()
            .filter(|w| !is.iter().any(|o| o.ticker == w.ticker))
            .map(|w| w.ticker.clone())
            .collect();
        if listed.is_empty() && delisted.is_empty() && before.contains_key(key) {
            continue;
        }
        out.push(crate::algo::ChainListing {
            venue: key.0.clone(),
            underlying: key.1.clone(),
            listed,
            delisted,
        });
    }
    out
}

fn break_book(report: &mut Writer, now: i64, error: &str) {
    tracing::error!(%error, "the account's book could not be read; the algo is not started");
    report.update(|r| {
        r.last_failure = Some(LastFailure {
            at_micros: now,
            what: format!("its book could not be read: {error}"),
        })
    });
}

#[cfg(test)]
mod restart_tests {
    use super::*;
    use crate::{Instrument, Scope};

    fn record(alias: &str, ticker: &str, enabled: bool) -> Record {
        Record {
            strategy: "s1".into(),
            venue: "paper".into(),
            alias: alias.into(),
            scope: Scope::new([Instrument::new("hyperliquid", ticker)]),
            limits: None,
            enabled,
            paused: false,
            params: Default::default(),
        }
    }

    #[test]
    fn a_new_scope_or_account_restarts_the_runner_and_nothing_else_does() {
        let hype = Scope::new([Instrument::new("hyperliquid", "HYPE")]);
        assert_eq!(
            restart_for(
                "a1",
                ("paper", "p1"),
                "s1",
                &hype,
                &record("p1", "HYPE", false)
            ),
            None
        );
        assert_eq!(
            restart_for(
                "a1",
                ("paper", "p1"),
                "s1",
                &hype,
                &record("p1", "HYPE", true)
            ),
            None
        );
        let why = restart_for(
            "a1",
            ("paper", "p1"),
            "s1",
            &hype,
            &record("p1", "BTC", false),
        )
        .unwrap();
        assert!(why.contains("scope of a1 changed"), "{why}");
        let why = restart_for(
            "a1",
            ("paper", "p1"),
            "s1",
            &hype,
            &record("p2", "HYPE", false),
        )
        .unwrap();
        assert!(why.contains("paper/p2"), "{why}");
        let why = restart_for(
            "a1",
            ("paper", "p1"),
            "s0",
            &hype,
            &record("p1", "HYPE", false),
        )
        .unwrap();
        assert!(why.contains("strategy of a1 changed to s1"), "{why}");
    }

    #[test]
    fn a_counter_whose_name_is_no_galata_token_refuses_the_start() {
        assert_eq!(
            counters_ok("a1", &["stops".into(), "stuck_cancels".into()]),
            Ok(())
        );
        let why = counters_ok("a1", &["stops".into(), "take profit".into()]).unwrap_err();
        assert!(why.contains("a1") && why.contains("take profit"), "{why}");
    }

    #[test]
    fn a_declaration_that_contradicts_itself_refuses_the_start() {
        use galata_wire::params::{ParamSpec, Per, Riskier};
        let budget = ParamSpec::usd("budget", "228")
            .range("50", "400")
            .per(Per::Class)
            .riskier(Riskier::Higher);
        assert_eq!(params_ok("a1", std::slice::from_ref(&budget)), Ok(()));
        let outside = ParamSpec::usd("budget", "500").range("50", "400");
        let why = params_ok("a1", &[outside]).unwrap_err();
        assert!(why.contains("a1") && why.contains("budget"), "{why}");
        let why = params_ok("a1", &[budget.clone(), budget]).unwrap_err();
        assert!(why.contains("twice"), "{why}");
    }

    #[test]
    fn a_pause_does_not_restart_the_runner() {
        let hype = Scope::new([Instrument::new("hyperliquid", "HYPE")]);
        let mut paused = record("p1", "HYPE", true);
        paused.paused = true;
        assert_eq!(
            restart_for("a1", ("paper", "p1"), "s1", &hype, &paused),
            None
        );
    }
}
