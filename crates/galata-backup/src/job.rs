//! **One backup run on the Mac** (`offsite-backup`, tasks 4.2 to 4.5): what a
//! repository holds, restic run against the backup host's append-only
//! rest-server, and the report it leaves.
//!
//! ```text
//!   galata-records   var/ledger  var/paper  var/state  the machine's configuration   hourly
//!   galata-market    var/archive: a run a compaction overlapped is failed, retried  hourly
//!   galata-reference galata-research's reference store                             daily
//! ```
//!
//! **A compaction cannot be waited for.** It runs in the flows container, and
//! each Apple container is a VM of its own: a file lock taken in one is not
//! seen in another or on the host (measured 2026-12-02). So the archive's run
//! lists the archive before and after, and a file gone in between means a
//! compaction overlapped it: the run is reported failed, and the next hour's
//! is the retry. Capture's new files are not a change: only a removal is.
//!
//! **Never a tape, a log, a token or a secrets file**: each repository names
//! its paths, and nothing else is read. The report names the repository,
//! its last success and failure, its newest snapshot and its size: no path
//! from the record, no address, no figure.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use serde_json::Value;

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

/// Every file under `root`, by its path below it: the archive as a run
/// starts and as it ends.
pub fn listing(root: &Path) -> Result<BTreeSet<PathBuf>, String> {
    let mut out = BTreeSet::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let entries = std::fs::read_dir(&dir)
            .map_err(|e| format!("{} could not be listed: {e}", dir.display()))?;
        for entry in entries {
            let entry = entry.map_err(|e| format!("{} could not be listed: {e}", dir.display()))?;
            let path = entry.path();
            match entry.file_type() {
                Ok(t) if t.is_dir() => dirs.push(path),
                Ok(_) => {
                    if let Ok(rel) = path.strip_prefix(root) {
                        out.insert(rel.to_path_buf());
                    }
                }
                Err(_) => {}
            }
        }
    }
    Ok(out)
}

/// **Whether a compaction overlapped a run**: how many files the run began
/// with are gone at its end. New files are capture's and change nothing.
pub fn removed_during(before: &BTreeSet<PathBuf>, after: &BTreeSet<PathBuf>) -> usize {
    before.difference(after).count()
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
pub(crate) fn restic_env(repo: Repo) -> Vec<(&'static str, String)> {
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
pub(crate) fn restic(
    restic: &Path,
    args: &[&str],
    env: &[(&'static str, String)],
) -> Result<String, String> {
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

/// restic's exit code for a repository that does not exist (restic 0.17 and
/// later).
const NO_REPOSITORY: i32 = 10;

/// **Whether the repository exists**, told apart from not reaching it. Only a
/// repository restic says is not there is made; a backup host that does not
/// answer is said as that, never as a repository that could not be made
/// (2026-12-03: a stopped NAS read as "the repository could not be made").
fn repository_exists(restic_bin: &Path, env: &[(&'static str, String)]) -> Result<bool, String> {
    let out = Command::new(restic_bin)
        .args(["cat", "config"])
        .envs(env.iter().map(|(k, v)| (*k, v.as_str())))
        .output()
        .map_err(|e| format!("restic could not be run: {e}"))?;
    match out.status.code() {
        Some(0) => Ok(true),
        Some(NO_REPOSITORY) => Ok(false),
        _ => Err(format!("the repository could not be read: {}", said(&out))),
    }
}

/// **One run**: the repository made where it has none yet, the paths backed
/// up (the archive refused when a compaction overlapped it), and the
/// repository's size read.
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
    if !repository_exists(restic_bin, &env)? {
        restic(restic_bin, &["init"], &env)
            .map_err(|e| format!("the repository could not be made: {e}"))?;
    }
    let archive = root.join("var/archive");
    let before = match repo {
        Repo::Market => Some(listing(&archive)?),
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
    if let Some(before) = before {
        let gone = removed_during(&before, &listing(&archive)?);
        if gone > 0 {
            return Err(format!(
                "a compaction overlapped the run: {gone} archive files went while it read \
                 (snapshot {snapshot} may hold a segment twice); the next run retries"
            ));
        }
    }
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
    fn only_a_removal_says_a_compaction_overlapped() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("hyperliquid/2026-12-02")).unwrap();
        for f in [
            "hyperliquid/2026-12-02/a.parquet",
            "hyperliquid/2026-12-02/b.parquet",
        ] {
            std::fs::write(d.path().join(f), "x").unwrap();
        }
        let before = listing(d.path()).unwrap();
        assert_eq!(before.len(), 2);
        // Capture adds a segment: not an overlap.
        std::fs::write(d.path().join("hyperliquid/2026-12-02/c.parquet"), "x").unwrap();
        assert_eq!(removed_during(&before, &listing(d.path()).unwrap()), 0);
        // A compaction merges a and b into m: an overlap.
        std::fs::write(d.path().join("hyperliquid/2026-12-02/m.parquet"), "xx").unwrap();
        for f in ["a", "b"] {
            std::fs::remove_file(d.path().join(format!("hyperliquid/2026-12-02/{f}.parquet")))
                .unwrap();
        }
        assert_eq!(removed_during(&before, &listing(d.path()).unwrap()), 2);
    }

    #[test]
    fn the_snapshot_is_read_from_resticts_summary() {
        let out = "{\"message_type\":\"status\"}\n{\"message_type\":\"summary\",\"snapshot_id\":\"abc123\"}\n";
        assert_eq!(snapshot_of(out).as_deref(), Some("abc123"));
        assert_eq!(snapshot_of("{}"), None);
    }

    /// A stand-in restic that exits with `code`, saying `said` on stderr.
    fn restic_exiting(dir: &Path, code: i32, said: &str) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(format!("restic-{code}"));
        std::fs::write(
            &path,
            format!("#!/bin/sh\necho '{said}' >&2\nexit {code}\n"),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[test]
    fn only_a_repository_restic_says_is_missing_is_made() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(
            repository_exists(&restic_exiting(d.path(), 0, ""), &[]),
            Ok(true)
        );
        assert_eq!(
            repository_exists(
                &restic_exiting(d.path(), NO_REPOSITORY, "Fatal: repository does not exist"),
                &[]
            ),
            Ok(false)
        );
        // A backup host that does not answer: said as that, and nothing made.
        let unreachable = repository_exists(
            &restic_exiting(
                d.path(),
                1,
                "Fatal: unable to open repository: dial tcp: i/o timeout",
            ),
            &[],
        )
        .unwrap_err();
        assert!(
            unreachable.starts_with("the repository could not be read"),
            "{unreachable}"
        );
        assert!(unreachable.contains("i/o timeout"), "{unreachable}");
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
