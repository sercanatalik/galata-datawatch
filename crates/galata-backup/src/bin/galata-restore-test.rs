//! **galata-restore-test**: the weekly restore test (`add-state-backup`,
//! task 6.1). Restores both repositories into a scratch folder, reads the
//! ledger record, rebuilds the buckets into a throwaway broker, rebuilds one
//! archive day's tape, removes the scratch folder, and writes
//! `restore-test.json` to the status folder.
//!
//! ```text
//! galata-restore-test --records rest:<url>/galata-records --market rest:<url>/galata-market \
//!     --status /app/var/status --scratch /tmp/restore-test
//! ```
//!
//! Its secrets (the repositories' password, both rest-server logins) in its
//! environment, handed by the launcher; the deployment's configuration in
//! `GALATA_CONFIG`. Exits non-zero when a step failed.

use std::path::PathBuf;
use std::process::ExitCode;

use galata_backup::restore::{self, Repositories, Tools};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let value = |flag: &str| {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let (Some(records), Some(market), Some(status), Some(scratch)) = (
        value("--records"),
        value("--market"),
        value("--status"),
        value("--scratch"),
    ) else {
        eprintln!(
            "usage: galata-restore-test --records <repo> --market <repo> --status <dir> --scratch <dir>"
        );
        return ExitCode::from(2);
    };
    let Ok(config) = std::env::var("GALATA_CONFIG") else {
        eprintln!("galata-restore-test: GALATA_CONFIG names no configuration");
        return ExitCode::from(2);
    };
    let tools = Tools {
        restic: value("--restic").unwrap_or_else(|| "restic".into()).into(),
        nats_server: value("--nats-server")
            .unwrap_or_else(|| "nats-server".into())
            .into(),
        tape_rebuild: value("--tape-rebuild")
            .unwrap_or_else(|| "galata-tape-rebuild".into())
            .into(),
        config: config.into(),
    };
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    let report = runtime.block_on(restore::run(
        &Repositories { records, market },
        &tools,
        &PathBuf::from(scratch),
    ));
    if let Err(e) = restore::write_report(&PathBuf::from(status), &report) {
        eprintln!("galata-restore-test: {e}");
        return ExitCode::FAILURE;
    }
    match (&report.failed_step, &report.why) {
        (Some(step), Some(why)) => {
            eprintln!("galata-restore-test: failed at {step}: {why}");
            ExitCode::FAILURE
        }
        _ => ExitCode::SUCCESS,
    }
}
