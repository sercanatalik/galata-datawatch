//! **galata-backup**: the backup host's live copy of the broker's
//! authoritative state (`add-state-backup`).
//!
//! ```text
//! galata-backup --broker nats://<host>:4222 --out /data/state
//! ```
//!
//! Its bus password in `GALATA_BROKER_PASSWORD_BACKUP` (a Docker secret on
//! the backup host). Exits on a failure it cannot go past, for its service
//! manager to start it again; nothing is written twice.

use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--version") {
        println!("galata-backup {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let value = |flag: &str| {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let (Some(broker), Some(out)) = (value("--broker"), value("--out")) else {
        eprintln!("usage: galata-backup --broker <url> --out <dir>");
        return ExitCode::from(2);
    };
    // The variable itself, or a file it names, as a Docker secret is handed
    // over (`GALATA_BROKER_PASSWORD_BACKUP_FILE=/run/secrets/...`).
    let password = std::env::var("GALATA_BROKER_PASSWORD_BACKUP")
        .ok()
        .or_else(|| {
            let file = std::env::var("GALATA_BROKER_PASSWORD_BACKUP_FILE").ok()?;
            std::fs::read_to_string(file)
                .ok()
                .map(|p| p.trim().to_string())
        });
    let Some(password) = password.filter(|p| !p.is_empty()) else {
        eprintln!(
            "galata-backup: neither GALATA_BROKER_PASSWORD_BACKUP nor the file \
             GALATA_BROKER_PASSWORD_BACKUP_FILE names holds the bus password"
        );
        return ExitCode::from(2);
    };
    let dir = PathBuf::from(out);
    if !dir.is_dir() {
        eprintln!("galata-backup: no folder at {}", dir.display());
        return ExitCode::FAILURE;
    }
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    let ran = runtime.block_on(async {
        let client = galata_backup::connect(&broker, &password).await?;
        tracing::info!(out = %dir.display(), "copying the broker's authoritative state");
        galata_backup::copy_all(client, dir).await
    });
    match ran {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("galata-backup: {why}");
            ExitCode::FAILURE
        }
    }
}
