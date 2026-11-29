//! `galata-paper`: execute paper orders against the bus's market data, and
//! publish paper accounts (`add-paper-trading`).
//!
//! Read from the environment, as a service in its container is started:
//!
//! ```text
//!   galata-paper
//!
//!   GALATA_CONFIG                   the composed document: [broker] url, [paper]
//!   GALATA_BROKER_PASSWORD_PAPER    its broker password (a secret)
//! ```
//!
//! `[paper]`, every key optional:
//!
//! ```toml
//! [paper]
//! root = "var/paper"                # its record, owner-only
//! tape = "var/paper-tape"           # the projection galata-markets reads
//! checkpoint_secs = 600             # engine time between checkpoints
//! projection_secs = 60
//! stale_secs = { hyperliquid = 10 } # per venue; others use default_stale_secs
//! default_stale_secs = 30
//! ```

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use galata_broker::{GALATA_PAPER, password_var};
use galata_datawatch::config::{ConfigSource, EnvSecrets, FileSource, SecretSource};
use galata_paper::core::Config;
use galata_paper::run::{Settings, run};

fn settings() -> Result<Settings, String> {
    let (text, origin) = FileSource::from_env("config/datawatch.toml")
        .and_then(|f| f.read())
        .map_err(|e| e.to_string())?;
    let path = format!("{origin:?}");
    let doc: toml::Table = toml::from_str(&text).map_err(|e| format!("{path}: {e}"))?;
    let broker_url = doc
        .get("broker")
        .and_then(|b| b.get("url"))
        .and_then(|u| u.as_str())
        .ok_or_else(|| format!("{path} declares no [broker] url: galata-paper reads the bus"))?
        .to_string();
    let paper = doc
        .get("paper")
        .and_then(|p| p.as_table())
        .cloned()
        .unwrap_or_default();
    let text_of = |key: &str, default: &str| -> Result<PathBuf, String> {
        match paper.get(key) {
            None => Ok(PathBuf::from(default)),
            Some(v) => v
                .as_str()
                .map(PathBuf::from)
                .ok_or_else(|| format!("{path}: [paper] {key} is not text")),
        }
    };
    let secs_of = |key: &str, default: i64| -> Result<i64, String> {
        match paper.get(key) {
            None => Ok(default),
            Some(v) => v
                .as_integer()
                .filter(|s| *s > 0)
                .ok_or_else(|| format!("{path}: [paper] {key} is not a positive whole number")),
        }
    };
    let mut config = Config {
        fees: galata_paper::fees::schedule(),
        default_stale_micros: secs_of("default_stale_secs", 30)? * 1_000_000,
        ..Config::default()
    };
    if let Some(table) = paper.get("stale_secs") {
        let table = table
            .as_table()
            .ok_or_else(|| format!("{path}: [paper] stale_secs is not a table"))?;
        let mut bounds = BTreeMap::new();
        for (venue, secs) in table {
            let secs = secs
                .as_integer()
                .filter(|s| *s > 0)
                .ok_or_else(|| format!("{path}: [paper] stale_secs.{venue} is not positive"))?;
            bounds.insert(venue.clone(), secs * 1_000_000);
        }
        config.stale_micros = bounds;
    }
    let password = EnvSecrets
        .secret(&password_var(GALATA_PAPER))
        .map(|s| s.expose().to_string())
        .map_err(|e| e.to_string())?;
    // The status folder, where its report goes: the deployment's `[paths]
    // status`, as every service's.
    let status = doc
        .get("paths")
        .and_then(|p| p.get("status"))
        .and_then(|v| v.as_str())
        .map(PathBuf::from);
    Ok(Settings {
        status,
        broker_url,
        password,
        root: text_of("root", "var/paper")?,
        tape: text_of("tape", "var/paper-tape")?,
        config,
        checkpoint_micros: secs_of("checkpoint_secs", 600)? * 1_000_000,
        projection_every: Duration::from_secs(secs_of("projection_secs", 60)? as u64),
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let settings = match settings() {
        Ok(s) => s,
        Err(e) => {
            tracing::error!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let stop = async {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("a SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    };
    match run(settings, stop).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}
