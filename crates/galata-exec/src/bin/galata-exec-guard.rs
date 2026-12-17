//! **galata-exec-guard `<venue>`**: cancels every open order on the algo
//! accounts galata-exec trades while galata-exec's heartbeat is stale
//! (`add-hyperliquid-algo-execution`), and on its shared accounts the orders
//! bearing a galata mark and no other (`add-exec-shared-accounts`). Signs
//! with an API wallet of its own, and cancels alone.

use std::process::ExitCode;
use std::time::Duration;

use galata_datawatch::adapters;
use galata_datawatch::config::{Adapters, Config, EnvSecrets, FileSource, SecretSource};
use galata_exec::config::Network;
use galata_exec::guard::{Canceller, Guard};
use galata_exec::run::{HeartbeatReader, Metered, Started, guard_status, key, write_status};
use galata_exec::sign;
use galata_exec::venue::{Http, Signer, now_ms};

/// The longest one check may take (GAL-52): a round the venue holds up is
/// left, said, and the report written, so health never reads a working guard
/// as stopped. Each request already gives up within seconds.
const CHECK_LIMIT: Duration = Duration::from_secs(45);

/// How often the guard reads the heartbeat.
const EVERY: Duration = Duration::from_secs(5);

/// What the guard is metered to until it knows what it guards: its start's
/// few reads. Then [`galata_exec::run::guard_share`].
const START_SHARE: f64 = 0.02;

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
    tracing_subscriber::fmt()
        // `info` unless RUST_LOG says otherwise: with nothing set the
        // default is errors alone, and until 2026-12-12 every refusal,
        // every start line and every warning here went unwritten.
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [venue] = args.as_slice() else {
        eprintln!("usage: galata-exec-guard <venue>");
        return ExitCode::from(2);
    };
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    match runtime.block_on(start(venue)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("galata-exec-guard {venue} does not run: {why}");
            ExitCode::FAILURE
        }
    }
}

async fn start(venue: &str) -> Result<(), String> {
    let config = FileSource::from_env("config/datawatch.toml")
        .and_then(|source| Config::load(&source, &Resolver))
        .map_err(|e| e.to_string())?;
    let secrets = EnvSecrets;
    // Derive's guard (`add-derive-algo-execution`): its own key and
    // cancel_all; nothing of Hyperliquid's below is started for it.
    if venue == galata_exec::config::DERIVE {
        return galata_exec::derive_guard::start(&config, &secrets, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    }
    let started = Started::read(&config, venue, &secrets)?;
    let network = match started.exec.network {
        Network::Mainnet => sign::Network::Mainnet,
        Network::Testnet => sign::Network::Testnet,
    };
    let signer = Signer::new(key(&secrets, &started.exec.guard_key_var)?, network);
    let http = Metered::new(Http::new(network), START_SHARE);
    galata_exec::accounts::wallet(
        &http,
        started.master_address,
        signer.address(),
        now_ms(),
        started.exec.agent_key_warn_days,
    )
    .await
    .map_err(|e| format!("the guard's wallet: {e}"))?;
    let (resolved, assets) = started.resolve(&http).await?;
    // Metered from here to one look over every account and dex a minute,
    // and never waiting long for it: a check that cannot be afforded fails,
    // is reported, and the next is 5 s on.
    let share = galata_exec::run::guard_share(resolved.0.len(), assets.dexes().len());
    let http = Metered::new(Http::new(network), share);
    galata_exec::venue::Venue::serving(&http);
    let mut guard = Guard::new(
        venue,
        http,
        Canceller::new(signer),
        resolved,
        assets,
        started.exec.heartbeat_stale_secs,
    );
    // On a shared account it cancels galata's orders alone
    // (add-exec-shared-accounts): what was placed by hand still rests.
    guard.set_shared(
        started.exec.shared.iter().cloned().collect(),
        started.shared_master(),
    );
    tracing::info!(venue, shared = ?started.exec.shared, share, "guarding");
    // **The bus, for galata's TWAP records** (add-exec-twap-orders, design
    // D2), as `exec-guard`: asked only while galata-exec is stopped, and
    // never needed to cancel an order. A guard that cannot reach it says so
    // and keeps guarding the orders.
    let shared_aliases: Vec<String> = started.exec.shared.to_vec();
    let bus_password = if shared_aliases.is_empty() {
        None
    } else {
        Some(
            secrets
                .secret(&galata_broker::password_var(
                    galata_broker::GALATA_EXEC_GUARD,
                ))
                .map_err(|e| e.to_string())?,
        )
    };
    let bus_url = config.broker.as_ref().map(|b| b.url.clone());
    let mut bus: Option<async_nats::Client> = None;
    let stale_ms = started.exec.heartbeat_stale_secs * 1_000;
    let mut tick = tokio::time::interval(EVERY);
    let mut beats = HeartbeatReader::default();
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(()),
            _ = tick.tick() => {
                let beat = beats.read(&started.status, venue);
                guard.set_known(galata_exec::run::open_dexes(&started.status, venue));
                let stale = beat.is_none_or(|h| now_ms().saturating_sub(h) > stale_ms);
                if stale && let Some(password) = &bus_password {
                    let read = match (&bus, &bus_url) {
                        (_, None) => Err("[broker] is not declared".to_string()),
                        (Some(client), _) => Ok(client.clone()),
                        (None, Some(url)) => galata_exec::bus::connect_guard(url, password.expose()).await,
                    };
                    let records = match read {
                        Ok(client) => {
                            bus = Some(client.clone());
                            galata_exec::bus::guard_twap_records(&client, venue, &shared_aliases).await
                        }
                        Err(why) => Err(why),
                    };
                    if let Err(why) = &records {
                        tracing::error!(why, "galata's TWAP records could not be read");
                    }
                    guard.set_twap_records(records);
                }
                let n = guard.check_within(beat, now_ms(), CHECK_LIMIT).await;
                if n > 0 {
                    tracing::warn!(cancelled = n, "galata-exec's heartbeat is stale: its orders were cancelled");
                }
                guard.report.heartbeat_reads_failed = beats.failed();
                if let Err(e) = write_status(&started.status, &guard_status(venue), &guard.report) {
                    tracing::warn!(error = %e, "the guard's status could not be written");
                }
            }
        }
    }
}
