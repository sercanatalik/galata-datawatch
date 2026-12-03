//! **galata-backup**: the backup host's live copy of the broker's
//! authoritative state (`add-state-backup`).
//!
//! ```text
//! galata-backup --broker nats://<host>:4222 --out /data/state \
//!               --password-file /run/secrets/backup_bus_password
//! ```
//!
//! Its bus password in a file, as the backup host's Docker hands a secret
//! over: never in its environment or its arguments. Exits on a failure it cannot go past, for its service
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
    let (Some(broker), Some(out), Some(file)) =
        (value("--broker"), value("--out"), value("--password-file"))
    else {
        eprintln!("usage: galata-backup --broker <url> --out <dir> --password-file <file>");
        return ExitCode::from(2);
    };
    let password = std::fs::read_to_string(&file)
        .ok()
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty());
    let Some(password) = password else {
        eprintln!("galata-backup: {file} does not hold the bus password");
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
