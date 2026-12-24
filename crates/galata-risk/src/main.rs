//! `galata-risk`: measure the book, evaluate the limits, publish.
//!
//! Read from the environment, as a service in its container is started:
//!
//! ```text
//!   galata-risk --markets <url> [--print-once]
//!
//!   GALATA_CONFIG                 the composed document: [broker] url, [risk],
//!                                 [risk_assets]
//!   GALATA_MARKETS_TOKEN_RISK     its galata-markets token (a secret)
//!   GALATA_BROKER_PASSWORD_RISK   its broker password (a secret)
//! ```
//!
//! Every 30 seconds it reads the book; it measures when a position changed,
//! and at least every five minutes for the prices. Each factor's daily history
//! is read once a UTC day, so Σ moves at the daily close. The one place this
//! crate reads the clock.

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Duration;

use galata_broker::{GALATA_RISK, GALATA_RISK_INBOX, password_var};
use galata_datawatch::config::{ConfigSource, EnvSecrets, FileSource, SecretSource};
use galata_risk::assets::Assets;
use galata_risk::book::{self, Holding, Leg, Unmeasured};
use galata_risk::follow::Follower;
use galata_risk::limits::{self, Limits};
use galata_risk::markets::{Markets, OPTIONS_VENUE};
use galata_risk::measure::{self, Daily};
use galata_risk::message;
use galata_risk::nonlinear;
use galata_risk::strategies::{self, Units};

const POLL: Duration = Duration::from_secs(30);
const MARKS: Duration = Duration::from_secs(5 * 60);
/// How much daily history Σ is estimated from: at λ 0.94 a day 400 days back
/// weighs 0.94⁴⁰⁰ ≈ 2e-11 of the newest, so more would change nothing.
const HISTORY_DAYS: i64 = 400;
const DAY: i64 = 86_400_000_000;

fn now_micros() -> i64 {
    jiff::Timestamp::now().as_microsecond()
}

/// A secret, through the one door secrets are read by.
fn secret(name: &str) -> Result<String, String> {
    EnvSecrets
        .secret(name)
        .map(|s| s.expose().to_string())
        .map_err(|e| e.to_string())
}

/// `--markets <url>`: where galata-markets answers. Not a secret, so an
/// argument rather than the environment.
fn markets_url() -> Result<String, String> {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == "--markets")
        .and_then(|k| args.get(k + 1).cloned())
        .ok_or_else(|| "usage: galata-risk --markets <url> [--print-once]".to_string())
}

struct Config {
    broker_url: String,
    limits: Limits,
    vega_shock_points: f64,
    /// The ladders' relative spot shocks (`option-risk`).
    spot_shocks: Vec<f64>,
    assets: Assets,
    /// The owner's sub-books (`risk-by-book`).
    groups: galata_risk::books::Groups,
}

fn config() -> Result<Config, String> {
    let (text, origin) = FileSource::from_env("config/datawatch.toml")
        .and_then(|f| f.read())
        .map_err(|e| e.to_string())?;
    let path = format!("{origin:?}");
    let doc: toml::Table = toml::from_str(&text).map_err(|e| format!("{path}: {e}"))?;
    let broker_url = doc
        .get("broker")
        .and_then(|b| b.get("url"))
        .and_then(|u| u.as_str())
        .ok_or_else(|| {
            format!("{path} declares no [broker] url: galata-risk publishes to the bus")
        })?
        .to_string();
    let risk = doc.get("risk").and_then(|r| r.as_table());
    let limits = Limits::parse(risk)?;
    let vega_shock_points = limits::vega_shock_points(risk);
    let spot_shocks = limits::spot_shocks(risk)?;
    let assets = Assets::parse(doc.get("risk_assets").and_then(|r| r.as_table()))?;
    let groups = galata_risk::books::Groups::parse(risk.and_then(|r| r.get("books")))?;
    Ok(Config {
        broker_url,
        limits,
        vega_shock_points,
        spot_shocks,
        assets,
        groups,
    })
}

/// The three limits' figures: VaR, gross, and the largest factor's share. A
/// position that could not be valued withholds every figure it would be in.
fn figures(
    book: &book::Book,
    risk: &Result<measure::Risk, Vec<Unmeasured>>,
) -> [Result<f64, Vec<Unmeasured>>; 3] {
    let withheld = |more: &[Unmeasured]| {
        let mut r = book.unmeasured.clone();
        r.extend(more.iter().cloned());
        r
    };
    let var = match risk {
        Ok(r) if book.unmeasured.is_empty() => Ok(r.var_99_usd),
        Ok(_) => Err(withheld(&[])),
        Err(why) => Err(withheld(why)),
    };
    let gross = book.gross_usd.ok_or_else(|| book.unmeasured.clone());
    let share = match risk {
        Ok(r) if book.unmeasured.is_empty() => {
            Ok(r.shares.iter().map(|s| s.share_pct).fold(0.0, f64::max))
        }
        Ok(_) => Err(withheld(&[])),
        Err(why) => Err(withheld(why)),
    };
    [var, gross, share]
}

/// `--print-once`: measure the book once and print the measurement it would
/// publish, with no bus — for an operator, and for checking a deployment
/// before it publishes.
async fn print_once() -> Result<(), String> {
    let cfg = config()?;
    let markets = Markets::new(&markets_url()?, secret("GALATA_MARKETS_TOKEN_RISK")?);
    let books = markets.books().await?;
    let mut history = BTreeMap::new();
    let (figures, _) = measure_once(
        &markets,
        &books.real,
        &books.greeks_read,
        &mut history,
        now_micros(),
        &cfg,
        &[],
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&figures).expect("JSON"));
    for (alias, holdings) in &books.paper {
        let paper =
            measure_paper(&markets, alias, holdings, &mut history, now_micros(), &cfg).await?;
        println!("{}", serde_json::to_string_pretty(&paper).expect("JSON"));
    }
    Ok(())
}

async fn run() -> Result<(), String> {
    let cfg = config()?;
    let markets = Markets::new(&markets_url()?, secret("GALATA_MARKETS_TOKEN_RISK")?);
    let password = secret(&password_var(GALATA_RISK))?;
    let bus = async_nats::ConnectOptions::new()
        .user_and_password(GALATA_RISK.into(), password)
        .custom_inbox_prefix(GALATA_RISK_INBOX)
        .connect(&cfg.broker_url)
        .await
        .map_err(|e| format!("the bus at {}: {e}", cfg.broker_url))?;
    let js = async_nats::jetstream::new(bus);
    // Where the limits stood when this process last published: a restart is
    // not a change.
    let mut before = markets.last_states().await.unwrap_or_default();
    tracing::info!(states = ?before, "starting from the last published limit states");

    let mut history: BTreeMap<String, (i64, Vec<Daily>)> = BTreeMap::new();
    let mut last_book: Option<Vec<Holding>> = None;
    let mut last_measured = std::time::Instant::now() - MARKS;
    // Each paper account, measured apart (`add-strategy-risk`, D4).
    let mut last_paper: BTreeMap<String, (Vec<Holding>, std::time::Instant)> = BTreeMap::new();
    let mut follower = Follower::default();
    loop {
        match markets.books().await {
            Err(e) => tracing::warn!(error = %e, "the book could not be read; trying again"),
            Ok(books) => {
                for (alias, holdings) in &books.paper {
                    let due = last_paper
                        .get(alias)
                        .is_none_or(|(held, at)| held != holdings || at.elapsed() >= MARKS);
                    if !due {
                        continue;
                    }
                    let now = now_micros();
                    match measure_paper(&markets, alias, holdings, &mut history, now, &cfg).await {
                        Err(e) => {
                            tracing::warn!(%alias, error = %e, "a paper account could not be measured; trying again")
                        }
                        Ok(figures_msg) => {
                            publish(&js, &message::paper_figures(alias), &figures_msg).await?;
                            last_paper.insert(
                                alias.clone(),
                                (holdings.clone(), std::time::Instant::now()),
                            );
                        }
                    }
                }
                last_paper.retain(|alias, _| books.paper.contains_key(alias));
                let holdings = books.real;
                let changed = last_book.as_ref() != Some(&holdings);
                if changed || last_measured.elapsed() >= MARKS {
                    // Held options, followed into capture before they are
                    // measured (`option-risk`, design D7); a failed add never
                    // stops the measurement and is tried again next time.
                    for (option, why) in follower.follow(&holdings, |ask| markets.watch(ask)).await
                    {
                        tracing::warn!(%option, %why, "a held option could not be added to the watchlist");
                    }
                    let now = now_micros();
                    match measure_once(
                        &markets,
                        &holdings,
                        &books.greeks_read,
                        &mut history,
                        now,
                        &cfg,
                        &before,
                    )
                    .await
                    {
                        Err(e) => {
                            tracing::warn!(error = %e, "the book could not be measured; trying again")
                        }
                        Ok((figures_msg, states)) => {
                            publish(&js, message::FIGURES, &figures_msg).await?;
                            for (limit, from, _) in limits::changes(&before, &states) {
                                let to = &states
                                    .iter()
                                    .find(|(n, _)| *n == limit)
                                    .expect("a change names a limit")
                                    .1;
                                publish(
                                    &js,
                                    message::LIMITS,
                                    &message::change(now, &limit, &from, to),
                                )
                                .await?;
                                tracing::info!(%limit, %from, to = to.word(), "a limit changed state");
                            }
                            before = states
                                .iter()
                                .map(|(n, s)| (n.clone(), s.word().to_string()))
                                .collect();
                            last_book = Some(holdings);
                            last_measured = std::time::Instant::now();
                        }
                    }
                }
            }
        }
        tokio::time::sleep(POLL).await;
    }
}

async fn measure_once(
    markets: &Markets,
    holdings: &[Holding],
    greeks_read: &BTreeMap<(String, String), i64>,
    history: &mut BTreeMap<String, (i64, Vec<Daily>)>,
    now: i64,
    cfg: &Config,
    before: &[(String, String)],
) -> Result<(serde_json::Value, Vec<(String, limits::State)>), String> {
    let mut factors: Vec<String> = holdings
        .iter()
        .filter_map(|h| book::factor(h, &cfg.assets).ok().flatten())
        .collect();
    factors.sort();
    factors.dedup();
    let prices = markets.prices(&factors).await?;
    let book = book::book(holdings, &prices, &cfg.assets);
    // Each held factor's history, read once a UTC day.
    let today = now - now.rem_euclid(DAY);
    for f in book.exposures.keys() {
        if history.get(f).is_none_or(|(day, _)| *day != today) {
            history.insert(
                f.clone(),
                (today, markets.daily(f, now, HISTORY_DAYS).await?),
            );
        }
    }
    let held: BTreeMap<String, Vec<Daily>> = book
        .exposures
        .keys()
        .filter_map(|f| history.get(f).map(|(_, h)| (f.clone(), h.clone())))
        .collect();
    let risk = measure::risk(&book, &held);
    let options = measure::options(
        holdings,
        &prices,
        &cfg.assets,
        risk.as_ref().ok(),
        cfg.vega_shock_points,
    );
    let option_risk = option_risk(markets, holdings, greeks_read, &prices, now, cfg).await?;
    let [var, gross, share] = figures(&book, &risk);
    let states = limits::evaluate_all(&cfg.limits, [&var, &gross, &share], before);
    let mut measurement =
        message::figures(now, &code(), &book, &risk, &options, &option_risk, &states);
    // Each strategy's risk in the book, from each account's drill-down.
    let mut accounts: Vec<(&str, &str)> = holdings
        .iter()
        .map(|h| (h.venue.as_str(), h.account.as_str()))
        .collect();
    accounts.sort();
    accounts.dedup();
    let (units, by_account) = strategy_units(markets, &accounts).await;
    message::add_strategies(
        &mut measurement,
        &strategies::measure(&book, &risk, &prices, &units),
    );
    // Each sub-book's risk, and each strategy's within it (`risk-by-book`).
    let mut books = galata_risk::books::measure(&cfg.groups, &book, &risk, &prices, &by_account);
    galata_risk::books::add_vega(&mut books, &cfg.groups, holdings);
    message::add_books(&mut measurement, &books);
    Ok((measurement, states))
}

/// Every account's strategies, summed by name, and as read per account
/// (`venue/alias`); an account whose strategies could not be read is a
/// reason, never a strategy left out.
async fn strategy_units(
    markets: &Markets,
    accounts: &[(&str, &str)],
) -> (Units, BTreeMap<String, galata_risk::markets::StrategyUnits>) {
    let mut units = Units::new();
    let mut by_account = BTreeMap::new();
    for (venue, alias) in accounts {
        match markets.strategy_units(venue, alias).await {
            Ok(account) => {
                by_account.insert(format!("{venue}/{alias}"), account.clone());
                strategies::add(&mut units, account)
            }
            Err(e) => {
                units.insert(
                    format!("{venue}/{alias}"),
                    Err(vec![Unmeasured::new(
                        format!("{venue}/{alias}"),
                        format!("its strategies could not be read: {e}"),
                    )]),
                );
            }
        }
    }
    (units, by_account)
}

/// **A paper account measured as a book of its own** (`add-strategy-risk`,
/// D4): its holdings (each option's delta from its pricing), Σ over its own
/// factors, its strategies, and no limits. It never touches the real book.
async fn measure_paper(
    markets: &Markets,
    alias: &str,
    holdings: &[Holding],
    history: &mut BTreeMap<String, (i64, Vec<Daily>)>,
    now: i64,
    cfg: &Config,
) -> Result<serde_json::Value, String> {
    let options: Vec<String> = holdings
        .iter()
        .filter(|h| h.leg == Leg::Option)
        .map(|h| h.instrument.clone())
        .collect();
    let quotes = markets.option_quotes(&options).await?;
    let holdings = galata_risk::paper::with_deltas(holdings, &quotes);
    let mut factors: Vec<String> = holdings
        .iter()
        .filter_map(|h| book::factor(h, &cfg.assets).ok().flatten())
        .collect();
    factors.sort();
    factors.dedup();
    let prices = markets.prices(&factors).await?;
    // Each held factor's history, read once a UTC day, shared with the book.
    let today = now - now.rem_euclid(DAY);
    for f in &factors {
        if prices.contains_key(f) && history.get(f).is_none_or(|(day, _)| *day != today) {
            history.insert(
                f.clone(),
                (today, markets.daily(f, now, HISTORY_DAYS).await?),
            );
        }
    }
    let held: BTreeMap<String, Vec<Daily>> = factors
        .iter()
        .filter_map(|f| history.get(f).map(|(_, h)| (f.clone(), h.clone())))
        .collect();
    let (units, _) = strategy_units(markets, &[("paper", alias)]).await;
    Ok(galata_risk::paper::measurement(
        &galata_risk::paper::Inputs {
            alias,
            holdings: &holdings,
            prices: &prices,
            assets: &cfg.assets,
            history: &held,
            units: &units,
            now_micros: now,
            code: &code(),
            vega_shock_points: cfg.vega_shock_points,
        },
    ))
}

/// The options' non-linear figures (`option-risk`): each held Derive option's
/// pricing in one question, its reference data as cached, then the measure.
/// An option galata-markets has no reference for yet is the measure's reason,
/// not an error.
async fn option_risk(
    markets: &Markets,
    holdings: &[Holding],
    greeks_read: &BTreeMap<(String, String), i64>,
    prices: &BTreeMap<String, f64>,
    now: i64,
    cfg: &Config,
) -> Result<nonlinear::OptionRisk, String> {
    let mut names: Vec<String> = holdings
        .iter()
        .filter(|h| h.leg == Leg::Option && h.venue == OPTIONS_VENUE)
        .map(|h| h.instrument.clone())
        .collect();
    names.sort();
    names.dedup();
    let quotes = markets.option_quotes(&names).await?;
    let references = holdings
        .iter()
        .filter(|h| h.venue == OPTIONS_VENUE && h.leg == Leg::Option)
        .filter_map(|h| {
            Some((
                h.instrument.clone(),
                galata_risk::markets::Reference::of(h)?,
            ))
        })
        .collect();
    let measured = nonlinear::measure(&nonlinear::Inputs {
        holdings,
        prices,
        assets: &cfg.assets,
        quotes: &quotes,
        references: &references,
        shocks: &cfg.spot_shocks,
        expiries_shown: nonlinear::EXPIRIES_SHOWN,
        now_micros: now,
    });
    // The venue's delta $ and the revalued one should agree at 0 (design D2):
    // a gap says stale pricing or a convention drifting. Judged only while
    // the venue's greeks behind it are fresh: between two reads of them the
    // gap is the market's move since (`nonlinear::delta_check`).
    for u in &measured.underlyings {
        let Some((l, venue)) = u
            .ladder
            .as_ref()
            .and_then(|l| Some((l, l.venue_delta_usd?)))
        else {
            continue;
        };
        let Some(k) = measured.shocks.iter().position(|s| *s == 0.0) else {
            continue;
        };
        let revalued = l.options_delta_usd[k];
        let oldest_read = oldest_greeks_read(holdings, &u.factor, greeks_read, cfg);
        match nonlinear::delta_check(venue, revalued, oldest_read, now) {
            nonlinear::DeltaCheck::Differs => tracing::warn!(
                factor = %u.factor,
                venue,
                revalued,
                "the revalued delta $ differs from the venue's past tolerance, its greeks freshly read"
            ),
            nonlinear::DeltaCheck::Stale => tracing::debug!(
                factor = %u.factor,
                "the venue's greeks were not read recently; its delta $ is not compared"
            ),
            nonlinear::DeltaCheck::Agrees => {}
        }
    }
    Ok(measured)
}

/// The oldest read of the venue's greeks among the accounts holding a
/// revalued option on `factor`; `None` when any of them states no read.
fn oldest_greeks_read(
    holdings: &[Holding],
    factor: &str,
    greeks_read: &BTreeMap<(String, String), i64>,
    cfg: &Config,
) -> Option<i64> {
    let mut oldest: Option<i64> = None;
    for h in holdings.iter().filter(|h| {
        h.leg == Leg::Option
            && h.venue == OPTIONS_VENUE
            && book::factor(h, &cfg.assets).ok().flatten().as_deref() == Some(factor)
    }) {
        let read = *greeks_read.get(&(h.venue.clone(), h.account.clone()))?;
        oldest = Some(oldest.map_or(read, |o| o.min(read)));
    }
    oldest
}

fn code() -> String {
    format!("galata-risk@{}", env!("CARGO_PKG_VERSION"))
}

async fn publish(
    js: &async_nats::jetstream::Context,
    subject: &str,
    body: &serde_json::Value,
) -> Result<(), String> {
    js.publish(subject.to_string(), body.to_string().into())
        .await
        .map_err(|e| format!("publishing {subject}: {e}"))?
        .await
        .map_err(|e| format!("{subject} was not acknowledged: {e}"))?;
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    // The workspace's reqwest brings no crypto provider; install ring's, as
    // galata-datawatch's boot does.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let once = std::env::args().any(|a| a == "--print-once");
    match if once {
        print_once().await
    } else {
        run().await
    } {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error = %e, "galata-risk stopped");
            ExitCode::FAILURE
        }
    }
}
