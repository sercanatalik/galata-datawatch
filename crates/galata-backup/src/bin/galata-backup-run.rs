//! **galata-backup-run `<records|market|reference>`**: one backup of this
//! Mac to the backup host's append-only rest-server (`add-state-backup`).
//!
//! ```text
//! galata-backup-run records --root /app --status /app/var/status [--restic /usr/local/bin/restic]
//! ```
//!
//! The repository, its password and the rest-server's login in restic's own
//! environment, handed by the launcher (`RESTIC_REPOSITORY`,
//! `RESTIC_PASSWORD`, `RESTIC_REST_USERNAME`, `RESTIC_REST_PASSWORD`). It
//! writes `backup-<repo>.json` to the status folder, success or not, and
//! exits non-zero on a failure.

use std::path::PathBuf;
use std::process::ExitCode;

use galata_backup::job::{self, Repo, Report};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let value = |flag: &str| {
        args.iter()
            .position(|a| a == flag)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let Some(repo) = args.first().and_then(|a| Repo::parse(a)) else {
        eprintln!(
            "usage: galata-backup-run <records|market|reference> --root <dir> --status <dir>"
        );
        return ExitCode::from(2);
    };
    let (Some(root), Some(status)) = (value("--root"), value("--status")) else {
        eprintln!("galata-backup-run: --root and --status are required");
        return ExitCode::from(2);
    };
    let restic = PathBuf::from(value("--restic").unwrap_or_else(|| "restic".into()));
    let (root, status) = (PathBuf::from(root), PathBuf::from(status));
    let mut report = job::last_report(&status, repo).unwrap_or(Report {
        repo: repo.name().into(),
        repository: repo.repository().into(),
        ..Report::default()
    });
    let ran = job::run(repo, &root, &restic);
    let now = job::now_micros();
    report.written_micros = now;
    let code = match ran {
        Ok((snapshot, bytes)) => {
            report.last_success_micros = Some(now);
            report.snapshot = Some(snapshot);
            report.repository_bytes = bytes;
            ExitCode::SUCCESS
        }
        Err(why) => {
            eprintln!("galata-backup-run {}: {why}", repo.name());
            report.last_failure = Some((now, why));
            ExitCode::FAILURE
        }
    };
    if let Err(e) = job::write_report(&status, &report) {
        eprintln!("galata-backup-run {}: {e}", repo.name());
        return ExitCode::FAILURE;
    }
    code
}
