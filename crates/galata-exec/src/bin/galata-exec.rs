//! **galata-exec `<venue>`**: the one process that holds a venue trading key
//! (`add-hyperliquid-algo-execution`). Reads the configuration named by
//! `GALATA_CONFIG`, and from its environment: the API wallet's key, the
//! master's address, the ledger's fingerprint key and the `exec` bus password.
//! Refuses to start, naming why, on anything it cannot check.

use std::process::ExitCode;

use galata_broker::password_var;
use galata_datawatch::adapters;
use galata_datawatch::config::{Adapters, Config, EnvSecrets, FileSource, SecretSource};
use galata_exec::accounts;
use galata_exec::bus::{self, Serving, WalletCheck};
use galata_exec::config::Network;
use galata_exec::exec::Exec;
use galata_exec::run::{Metered, Started, exec_status, key, write_status};
use galata_exec::sign;
use galata_exec::venue::{Http, Signer, now_ms};

const USAGE: &str = "usage: galata-exec <venue>";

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
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    match runtime.block_on(start(venue)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("galata-exec {venue} does not run: {why}");
            ExitCode::FAILURE
        }
    }
}

async fn start(venue: &str) -> Result<(), String> {
    let config = FileSource::from_env("config/datawatch.toml")
        .and_then(|source| Config::load(&source, &Resolver))
        .map_err(|e| e.to_string())?;
    let _executor_lock = galata_exec::run::executor_lock(&config.paths.status, venue)?;
    let settings =
        galata_exec::config::ExecVenue::from_config(&config, venue).map_err(|e| e.to_string())?;
    if !settings.journal_placements {
        return serve_configured(&config, venue).await;
    }
    let broker = config
        .broker
        .as_ref()
        .ok_or("missing broker for journaled executor")?;
    let password = EnvSecrets
        .secret(&password_var(galata_broker::GALATA_EXEC))
        .map_err(|e| e.to_string())?;
    let client = bus::connect(&broker.url, password.expose()).await?;
    let claim = galata_exec::checkpoint::SignerClaim::acquire(client, venue).await?;
    // Only successful shutdown releases. Errors may leave unresolved operations.
    serve_configured(&config, venue).await?;
    claim.release().await
}

async fn serve_configured(config: &Config, venue: &str) -> Result<(), String> {
    let secrets = EnvSecrets;
    // Derive's module (`add-derive-algo-execution`): its own start checks and
    // serving; nothing of Hyperliquid's below is started for it.
    if venue == galata_exec::config::DERIVE {
        return galata_exec::derive_serve::start(config, &secrets, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    }
    let started = Started::read(config, venue, &secrets)?;
    let network = match started.exec.network {
        Network::Mainnet => sign::Network::Mainnet,
        Network::Testnet => sign::Network::Testnet,
    };
    let signer = Signer::new(key(&secrets, &started.exec.agent_key_var)?, network);
    let http = Metered::new(Http::new(network), started.exec.exec_share);

    let wallet = accounts::wallet(
        &http,
        started.master_address,
        signer.address(),
        now_ms(),
        started.exec.agent_key_warn_days,
    )
    .await
    .map_err(|e| e.to_string())?;
    if wallet.warn {
        tracing::warn!(days_left = ?wallet.days_left, "galata-exec's API wallet expires soon");
    }
    let (resolved, assets) = started.resolve(&http).await?;
    let agent = signer.address();
    let mut exec = Exec::new(
        venue,
        // The one budget: a second meter would be a second share.
        http.clone(),
        signer,
        resolved,
        assets,
        started.exec.action_cap_share,
    );
    exec.set_wallet(&wallet);
    // The shared accounts and their clients (add-exec-shared-accounts): with
    // none declared, every account is an algo account, as before.
    exec.set_shared(started.shared(venue), started.shared_master());
    write_status(&started.status, &exec_status(venue), &exec.report).map_err(|e| e.to_string())?;

    let broker = config
        .broker
        .as_ref()
        .ok_or("[broker] is not declared: galata-exec reads its orders from the bus")?;
    let password = secrets
        .secret(&password_var(galata_broker::GALATA_EXEC))
        .map_err(|e| e.to_string())?;
    let client = bus::connect(&broker.url, password.expose()).await?;
    tracing::info!(
        venue,
        accounts = ?started.exec.accounts,
        shared = ?started.exec.shared,
        "serving"
    );
    bus::serve(
        exec,
        &http,
        client,
        Serving {
            venue: venue.to_string(),
            aliases: started.exec.every_account(),
            status: started.status.clone(),
            wallet: WalletCheck {
                master: started.master_address,
                agent,
                warn_days: started.exec.agent_key_warn_days,
            },
            books_from_ms: started.exec.books_from_ms,
            adopt_after_ms: started.exec.adopt_after_ms,
            journal_placements: started.exec.journal_placements,
        },
        async {
            let _ = tokio::signal::ctrl_c().await;
        },
    )
    .await
}
