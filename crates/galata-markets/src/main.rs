//! **The service's process** (`add-galata-markets`): the deployment's
//! configuration for where the tape, the archive and the broker are; its
//! clients' tokens and its bus password from the environment, through the one
//! door secrets are read by; then serve until SIGTERM.
//!
//! ```text
//!   galata-markets [--listen ADDR]          ADDR defaults to 0.0.0.0:8780
//! ```
//!
//! **A broker that is away is not a reason not to serve.** History and
//! metadata answer from the tape; the bus is asked for in the background,
//! and the live stream says it is not yet reachable until it answers.

use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;

use galata_broker::{GALATA_MARKETS, GALATA_MARKETS_INBOX, password_var};
use galata_datawatch::adapters;
use galata_datawatch::config::{Adapters, Config, EnvSecrets, FileSource, SecretSource};
use galata_markets::access::Tokens;
use galata_markets::allocator::Allocator;
use galata_markets::fill::Normalisers;
use galata_markets::{Markets, service, status};

/// **jemalloc, on Linux** (`adopt-markets-jemalloc`): under bursts of large
/// history answers it gives memory back between them, where glibc kept about
/// 1 GB (`measure-markets-allocator`). Its settings are compiled in from the
/// workspace's `.cargo/config.toml`; [`Allocator`] reports them at start.
/// This binary alone: the other services in the image keep the system
/// allocator.
#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const USAGE: &str = "usage: galata-markets [--listen ADDR]";

/// Where the service listens inside its container; the launcher publishes it
/// on the Mac's tailnet address.
const DEFAULT_LISTEN: &str = "0.0.0.0:8780";

/// The configuration's venues, judged by the adapters this build carries.
struct Resolver;

impl Adapters for Resolver {
    fn supplies(&self, venue: &str, series: galata_wire::Series) -> bool {
        adapters::supplies(venue, series)
    }
    fn known(&self, venue: &str) -> bool {
        adapters::known().contains(&venue)
    }
    fn known_names(&self) -> Vec<&'static str> {
        adapters::known()
    }
    fn subscription_limit(&self, venue: &str) -> Option<u32> {
        adapters::subscription_limit(venue)
    }
    fn instrument_problem(&self, venue: &str, ticker: &str) -> Option<String> {
        adapters::instrument_problem(venue, ticker)
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let listen = match args.as_slice() {
        [] => DEFAULT_LISTEN.to_string(),
        [flag, addr] if flag == "--listen" => addr.clone(),
        [flag] if flag == "--help" || flag == "-h" => {
            println!(
                "{USAGE}\n\nServes market data from the tape, the archive and the bus. Reads the \
                 configuration named by GALATA_CONFIG, each client's token from \
                 GALATA_MARKETS_TOKEN_<CLIENT>, and its bus password from {}.",
                password_var(GALATA_MARKETS)
            );
            return ExitCode::SUCCESS;
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    // What it allocates with, as the allocator reports it. Not being able to
    // ask is said, and is no reason not to serve.
    match Allocator::read() {
        Ok(allocator) => tracing::info!(%allocator, "allocator"),
        Err(error) => tracing::warn!("the allocator could not be asked what it runs with: {error}"),
    }
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!("no runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve(&listen)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn serve(listen: &str) -> Result<(), String> {
    let addr: SocketAddr = listen
        .parse()
        .map_err(|e| format!("--listen {listen}: {e}"))?;
    let config = FileSource::from_env("config/datawatch.toml")
        .and_then(|source| Config::load(&source, &Resolver))
        .map_err(|e| e.to_string())?;
    let admitted = galata_markets::admit::Admitted::from_config(config.markets.as_ref())?;
    // telegram acts for the logins the admitted listener serves, and for
    // nobody where none is declared (telegram-client).
    let tokens = Tokens::from_source(&EnvSecrets)
        .map_err(|e| e.to_string())?
        .with_logins(
            admitted
                .as_ref()
                .map(|a| a.logins.clone())
                .unwrap_or_default(),
        );
    let asset_classes =
        galata_markets::asset_class::Declared::from_config(config.markets.as_ref())?;
    let environment = galata_markets::admit::Environment::from_config(
        config.markets.as_ref(),
        config.exec.as_ref(),
    )?;
    let normalisers = Normalisers::from_config(&config)?;

    let mut markets = Markets::over(config.paths.tape.clone());
    markets.archive = config.paths.archive.clone();
    markets.normalisers = normalisers;
    markets.health = galata_markets::health::Sources::from_config(&config);
    markets.pinned = galata_markets::watchlist::pinned_of(&config);
    // The ledger's projection, mounted read-only where one is declared: account
    // history up to its bound (add-markets-accounts, design D7).
    markets.ledger_tape = config
        .ledger
        .as_ref()
        .and_then(|ledger| ledger.tape.clone());
    // galata-paper's projection, read-only (add-paper-trading): `[paper]
    // tape`, or its default where that folder is mounted.
    let paper_tape = config
        .paper
        .as_ref()
        .and_then(|paper| paper.get("tape"))
        .and_then(|tape| tape.as_str())
        .unwrap_or("var/paper-tape");
    markets.paper_tape = Some(std::path::PathBuf::from(paper_tape)).filter(|p| p.is_dir());
    // How assets are named, as galata-risk names them (consolidate-valuation).
    markets.assets = galata_markets::assets_of(config.risk_assets.as_ref())?;
    // Its own settings (add-algo-runner): an algo's order rate, and how the
    // newest signals are kept.
    let settings = galata_markets::settings_of(config.markets.as_ref())?;
    markets.algo_orders_per_minute = settings.algo_orders_per_minute;
    markets.algo_report_allowance_secs = settings.algo_report_allowance_secs;
    // The accounts whose strategies are answered from bookings
    // (add-normalized-trade-model): none until one is named.
    markets.bookings = settings.bookings.clone();
    // The real accounts galata-exec trades: the only ones an algo's record may
    // name (add-hyperliquid-algo-execution).
    markets.exec_accounts = galata_markets::exec_accounts_of(config.exec.as_ref())?;
    // Where galata-exec's books begin: a real account's drill-down folds
    // its fills from there (exec-books-reset).
    markets.books_from = galata_markets::books_from_of(config.exec.as_ref())?;
    // The shared accounts and the clients granted real orders on them, read
    // as galata-exec reads them (add-exec-shared-accounts): a malformed limit
    // refuses the start.
    markets.exec_shared = galata_markets::exec_shared_of(config.exec.as_ref())?;
    markets.asset_classes = asset_classes;
    // Every change to the broker's authoritative buckets, kept on the host
    // (add-state-backup): a folder that is not there, or that others can
    // read, refuses the start.
    let state = galata_markets::state::StateLog::open(&settings.state)?;
    // What each algo did, counted from the first start that keeps it
    // (add-controlroom-algos).
    markets.algo_activity = galata_markets::algo_activity::Activity::open(
        &settings.state,
        galata_markets::now_micros(),
    )?;
    // Each algo's newest declared params (add-algo-params).
    markets.algo_params = galata_markets::algo_params::Declarations::open(&settings.state)?;
    // The newest signals, folded from the tape off the request path: the
    // whole lookback now, then what is new every refresh (design D9).
    tokio::spawn(galata_markets::signals::follow(
        markets.signals.clone(),
        markets.tape.clone(),
        settings.signals_lookback_days,
        std::time::Duration::from_secs(settings.signals_refresh_secs),
    ));

    // The bus, asked for in the background: a broker that is away delays the
    // live stream, never the rest.
    match &config.broker {
        Some(broker) => {
            let password = EnvSecrets
                .secret(&password_var(GALATA_MARKETS))
                .map_err(|e| e.to_string())?;
            let client = async_nats::ConnectOptions::with_user_and_password(
                GALATA_MARKETS.to_string(),
                password.expose().to_string(),
            )
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .retry_on_initial_connect()
            .connect(broker.url.as_str())
            .await
            .map_err(|e| format!("the bus could not be asked for: {e}"))?;
            tokio::spawn(status::follow(client.clone(), markets.statuses.clone()));
            tokio::spawn(galata_markets::watchlist::follow_listings(
                client.clone(),
                markets.listings.clone(),
            ));
            // Every algo's record (add-algo-runner, design D4): who an algo's
            // token is and what it may trade, followed from the bucket, so an
            // algo is added with no restart here.
            tokio::spawn(galata_markets::algos::follow(
                client.clone(),
                markets.algos.clone(),
            ));
            // The state folder and the buckets, made one before anything is
            // served: seeded at the first start, rebuilt on an empty broker,
            // compared otherwise (add-state-backup).
            let synced = galata_markets::state::sync(&client, &state).await;
            tracing::info!(sync = ?synced, "the state folder and the buckets");
            markets.state_sync = Some(synced);
            markets.bus = Some(client);
        }
        None => tracing::warn!(
            "the configuration names no broker: history and metadata are served, the live stream is not"
        ),
    }

    markets.state = Some(state);
    let markets = Arc::new(markets);
    // Each runner's counters, sampled though nobody reads them.
    tokio::spawn(galata_markets::algo_activity::follow(
        markets.clone(),
        galata_markets::algo_activity::SAMPLE_EVERY,
    ));
    // The listener admitted by tailnet login (tailnet-admission), where
    // `[markets.admitted]` declares one: bound before anything is served, so
    // a deployment that declares it and cannot have it does not start.
    let admitted = match admitted {
        Some(admitted) => {
            let at = admitted.listen;
            let listener = tokio::net::TcpListener::bind(at)
                .await
                .map_err(|e| format!("could not listen on {at} for admitted logins: {e}"))?;
            tracing::info!(
                addr = %at,
                logins = admitted.logins.len(),
                environment = environment.name.as_deref().unwrap_or("unnamed"),
                trades_real_accounts = environment.trades_real_accounts,
                "galata-markets serving admitted logins"
            );
            // Where the desk's watcher and voice requests go (design D9). One
            // with no address or no token is not forwarded to, and the rest
            // is served.
            let forwarding = galata_markets::forward::Forwarding::from_config(
                config.markets.as_ref(),
                &EnvSecrets,
            )?;
            let (watcher, voice) = forwarding.said();
            tracing::info!(watcher, voice, "forwarding for the desk");
            let app = galata_markets::admitted_service(
                Arc::new(admitted),
                &environment,
                Arc::new(forwarding),
                markets.clone(),
            );
            Some((listener, app))
        }
        None => None,
    };
    let app = service(tokens, markets);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("could not listen on {addr}: {e}"))?;
    tracing::info!(%addr, "galata-markets serving");
    let by_token = async {
        axum::serve(listener, app)
            .with_graceful_shutdown(stopped())
            .await
            .map_err(|e| e.to_string())
    };
    match admitted {
        Some((listener, app)) => {
            let by_login = async {
                axum::serve(listener, app)
                    .with_graceful_shutdown(stopped())
                    .await
                    .map_err(|e| e.to_string())
            };
            tokio::try_join!(by_token, by_login)?;
        }
        None => by_token.await?,
    }
    tracing::info!("asked to stop; stopped cleanly");
    Ok(())
}

/// SIGTERM, as launchd stops a service and `container` passes it on, or
/// SIGINT, by hand.
async fn stopped() {
    let mut term = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(term) => term,
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
            return;
        }
    };
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}
