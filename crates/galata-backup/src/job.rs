//! **One backup run on the Mac** (`offsite-backup`, tasks 4.2 to 4.5): what a
//! repository holds, restic run against the backup host's append-only
//! rest-server, and the report it leaves.
//!
//! ```text
//!   galata-records   var/ledger  var/paper  var/state  the machine's configuration   hourly
//!   galata-market    var/archive, under a shared hold: never mid-compaction         hourly
//!   galata-reference galata-research's reference store                             daily
//! ```
//!
//! **Never a tape, a log, a token or a secrets file**: each repository names
//! its paths, and nothing else is read. The report names the repository,
//! its last success and failure, its newest snapshot and its size: no path
//! from the record, no address, no figure.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The file every holder of a store root locks (`galata_segments::hold`).
pub const HOLD_FILE: &str = ".compact.lock";

/// How long a backup waits for a compaction to finish.
pub const HOLD_PATIENCE: Duration = Duration::from_secs(30 * 60);

/// What a repository is a backup of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Repo {
    /// The records: what cannot be fetched again, and is small.
    Records,
    /// The capture archive.
    Market,
    /// galata-research's reference store, into the market repository.
    Reference,
}

impl Repo {
    /// From its name on the command line.
    pub fn parse(name: &str) -> Option<Repo> {
        match name {
            "records" => Some(Repo::Records),
            "market" => Some(Repo::Market),
            "reference" => Some(Repo::Reference),
            _ => None,
        }
    }

    /// Its name, as its report and its tag say it.
    pub fn name(self) -> &'static str {
        match self {
            Repo::Records => "records",
            Repo::Market => "market",
            Repo::Reference => "reference",
        }
    }

    /// The repository on the backup host it writes to.
    pub fn repository(self) -> &'static str {
        match self {
            Repo::Records => "galata-records",
            Repo::Market | Repo::Reference => "galata-market",
        }
    }

    /// **What it backs up**, under `root`, where it exists: the records'
    /// folders and the machine's configuration files, the archive, or the
    /// reference store. Never a tape, a log, a token or `broker.env`.
    pub fn paths(self, root: &Path) -> Vec<PathBuf> {
        let named: &[&str] = match self {
            Repo::Records => &[
                "var/ledger",
                "var/paper",
                "var/state",
                "var/datawatch.overlay.toml",
                "var/containers.conf",
                "var/reference.local.toml",
                "var/algos.image",
                "var/backup.toml",
            ],
            Repo::Market => &["var/archive"],
            Repo::Reference => &["reference"],
        };
        named
            .iter()
            .map(|p| root.join(p))
            .filter(|p| p.exists())
            .collect()
    }
}

/// **A reader's hold on a store root**, on a read-only open: it waits while a
/// compaction holds the root, and keeps one from starting while it is held.
/// A root whose hold file does not exist has never been held.
pub fn hold_shared(root: &Path, patience: Duration) -> Result<Option<File>, String> {
    let path = root.join(HOLD_FILE);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{} could not be opened: {e}", path.display())),
    };
    let deadline = Instant::now() + patience;
    loop {
        match file.try_lock_shared() {
            Ok(()) => return Ok(Some(file)),
            Err(std::fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(500));
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(format!(
                    "{} stayed held by a compaction for {} min",
                    root.display(),
                    patience.as_secs() / 60
                ));
            }
            Err(std::fs::TryLockError::Error(e)) => {
                return Err(format!("{} could not be held: {e}", path.display()));
            }
        }
    }
}

/// **A repository's report**, `backup-<repo>.json` in the status folder.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    /// Which backup: `records`, `market`, `reference`.
    pub repo: String,
    /// The repository on the backup host.
    pub repository: String,
    /// When it last succeeded, in micros.
    pub last_success_micros: Option<i64>,
    /// The newest snapshot it wrote.
    pub snapshot: Option<String>,
    /// How large the repository is, in bytes, as of the last success.
    pub repository_bytes: Option<u64>,
    /// When it last failed, and why.
    pub last_failure: Option<(i64, String)>,
    /// When this report was written.
    pub written_micros: i64,
}

/// The report's file name.
pub fn report_name(repo: Repo) -> String {
    format!("backup-{}.json", repo.name())
}

/// The last report, where one was written.
pub fn last_report(status: &Path, repo: Repo) -> Option<Report> {
    let bytes = std::fs::read(status.join(report_name(repo))).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Write the report whole: under another name, then moved into place.
pub fn write_report(status: &Path, report: &Report) -> Result<(), String> {
    let name = format!("backup-{}.json", report.repo);
    let tmp = status.join(format!(".{name}.tmp"));
    std::fs::write(&tmp, serde_json::to_vec_pretty(report).expect("serialises"))
        .and_then(|()| std::fs::rename(&tmp, status.join(&name)))
        .map_err(|e| format!("the report could not be written: {e}"))
}

/// Now, in micros.
pub fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

/// The snapshot id in restic's `--json` backup output: its summary line.
pub fn snapshot_of(output: &str) -> Option<String> {
    output
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["message_type"] == "summary")
        .and_then(|v| v["snapshot_id"].as_str().map(str::to_string))
}

/// What restic said, without its arguments: a failure's reason.
fn said(out: &std::process::Output) -> String {
    let text = String::from_utf8_lossy(&out.stderr);
    let last = text
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("");
    format!("restic exited {}: {last}", out.status)
}

/// The vault's names for a repository's secrets, as the launcher hands them:
/// the repositories' password, and this job's rest-server login.
pub fn secret_names(repo: Repo) -> [&'static str; 2] {
    match repo {
        Repo::Records => [
            "GALATA_BACKUP_RESTIC_PASSWORD",
            "GALATA_BACKUP_REST_RECORDS",
        ],
        Repo::Market | Repo::Reference => {
            ["GALATA_BACKUP_RESTIC_PASSWORD", "GALATA_BACKUP_REST_MARKET"]
        }
    }
}

/// restic's own variables, from the vault's names, through the one door
/// secrets are read by. A name not handed over leaves restic's own variable
/// as the environment has it.
fn restic_env(repo: Repo) -> Vec<(&'static str, String)> {
    use galata_datawatch::config::{EnvSecrets, SecretSource};
    let [password, login] = secret_names(repo);
    [
        ("RESTIC_PASSWORD", password),
        ("RESTIC_REST_PASSWORD", login),
    ]
    .into_iter()
    .filter_map(|(theirs, ours)| {
        EnvSecrets
            .secret(ours)
            .ok()
            .map(|s| (theirs, s.expose().to_string()))
    })
    .collect()
}

/// Run restic with `args` and `env`; its standard output, or why it failed.
fn restic(restic: &Path, args: &[&str], env: &[(&'static str, String)]) -> Result<String, String> {
    let out = Command::new(restic)
        .args(args)
        .envs(env.iter().map(|(k, v)| (*k, v.as_str())))
        .output()
        .map_err(|e| format!("restic could not be run: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(said(&out))
    }
}

/// **One run**: the repository made where it has none yet, the paths backed
/// up (the archive under a shared hold), and the repository's size read.
/// The snapshot and the size, or why it failed. The repository, its password
/// and the rest-server's login come from restic's own environment
/// (`RESTIC_REPOSITORY`, `RESTIC_PASSWORD`, `RESTIC_REST_USERNAME`,
/// `RESTIC_REST_PASSWORD`).
pub fn run(repo: Repo, root: &Path, restic_bin: &Path) -> Result<(String, Option<u64>), String> {
    let paths = repo.paths(root);
    if paths.is_empty() {
        return Err(format!(
            "nothing to back up for {} under {}",
            repo.name(),
            root.display()
        ));
    }
    let env = restic_env(repo);
    if restic(restic_bin, &["cat", "config"], &env).is_err() {
        restic(restic_bin, &["init"], &env)
            .map_err(|e| format!("the repository could not be made: {e}"))?;
    }
    let _hold = match repo {
        Repo::Market => hold_shared(&root.join("var/archive"), HOLD_PATIENCE)?,
        _ => None,
    };
    let mut args: Vec<String> = vec![
        "backup".into(),
        "--json".into(),
        "--tag".into(),
        repo.name().into(),
        "--host".into(),
        "galata".into(),
    ];
    args.extend(paths.iter().map(|p| p.display().to_string()));
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let output = restic(restic_bin, &refs, &env)?;
    let snapshot = snapshot_of(&output).ok_or("restic named no snapshot")?;
    let bytes = restic(restic_bin, &["stats", "--json", "--mode", "raw-data"], &env)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v["total_size"].as_u64());
    Ok((snapshot, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_records_hold_what_cannot_be_fetched_again_and_no_tape_or_secret() {
        let d = tempfile::tempdir().unwrap();
        for p in [
            "var/ledger",
            "var/paper",
            "var/state",
            "var/tape",
            "var/ledger-tape",
            "var/logs",
            "var/tokens",
        ] {
            std::fs::create_dir_all(d.path().join(p)).unwrap();
        }
        for f in [
            "var/datawatch.overlay.toml",
            "var/broker.env",
            "var/containers.conf",
        ] {
            std::fs::write(d.path().join(f), "").unwrap();
        }
        let named: Vec<String> = Repo::Records
            .paths(d.path())
            .iter()
            .map(|p| p.strip_prefix(d.path()).unwrap().display().to_string())
            .collect();
        assert_eq!(
            named,
            vec![
                "var/ledger",
                "var/paper",
                "var/state",
                "var/datawatch.overlay.toml",
                "var/containers.conf"
            ]
        );
    }

    #[test]
    fn a_reader_waits_while_a_compaction_holds_the_archive() {
        let d = tempfile::tempdir().unwrap();
        assert!(
            hold_shared(d.path(), Duration::ZERO).unwrap().is_none(),
            "never held"
        );
        let lock = File::create(d.path().join(HOLD_FILE)).unwrap();
        lock.lock().unwrap();
        let refused = hold_shared(d.path(), Duration::from_millis(600)).unwrap_err();
        assert!(refused.contains("stayed held"), "{refused}");
        lock.unlock().unwrap();
        assert!(hold_shared(d.path(), Duration::ZERO).unwrap().is_some());
    }

    #[test]
    fn the_snapshot_is_read_from_resticts_summary() {
        let out = "{\"message_type\":\"status\"}\n{\"message_type\":\"summary\",\"snapshot_id\":\"abc123\"}\n";
        assert_eq!(snapshot_of(out).as_deref(), Some("abc123"));
        assert_eq!(snapshot_of("{}"), None);
    }

    #[test]
    fn a_failure_keeps_the_last_success() {
        let d = tempfile::tempdir().unwrap();
        let ok = Report {
            repo: "records".into(),
            repository: "galata-records".into(),
            last_success_micros: Some(5),
            snapshot: Some("s1".into()),
            ..Report::default()
        };
        write_report(d.path(), &ok).unwrap();
        let mut failed = last_report(d.path(), Repo::Records).unwrap();
        failed.last_failure = Some((9, "the backup host did not answer".into()));
        write_report(d.path(), &failed).unwrap();
        let read = last_report(d.path(), Repo::Records).unwrap();
        assert_eq!(read.last_success_micros, Some(5));
        assert_eq!(read.last_failure.unwrap().0, 9);
    }
}
