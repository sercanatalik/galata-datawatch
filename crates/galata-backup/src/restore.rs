//! **The weekly restore test** (`offsite-backup`, task 6.1): a backup is only
//! as good as a restore, so one is made and used.
//!
//! ```text
//!   1. restore the records    galata-records' latest snapshot, into scratch
//!   2. read the ledger record every segment of the restored record opens and reads
//!   3. rebuild the buckets    a throwaway broker, its buckets rebuilt from the
//!                             restored state folder, key counts compared
//!   4. restore an archive day galata-market's latest snapshot, yesterday only
//!   5. rebuild its tape       galata-tape-rebuild over the restored day
//! ```
//!
//! Each step's outcome goes into `restore-test.json`; the first failure ends
//! the run and is named as its step. The scratch folder is removed whatever
//! happened. **The report holds counts and step names only**: no path from the
//! record, no key, no value. What a failed rebuild wrote to standard error
//! goes to this job's own log instead, its last lines only.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::job;

/// The report's file name in the status folder.
pub const REPORT: &str = galata_datawatch::health::RESTORE_TEST_REPORT;

/// One step, as it went.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    /// Its name.
    pub step: String,
    /// Whether it succeeded.
    pub ok: bool,
    /// What it found: counts only.
    pub detail: String,
}

/// `restore-test.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    /// When it ran.
    pub ran_micros: i64,
    /// Whether every step succeeded.
    pub ok: bool,
    /// Each step, in order, as far as the run went.
    pub steps: Vec<Step>,
    /// The step that failed, where one did.
    pub failed_step: Option<String>,
    /// Why.
    pub why: Option<String>,
}

/// Where each repository is, and who reads it.
#[derive(Debug, Clone)]
pub struct Repositories {
    /// `rest:<url>/galata-records`.
    pub records: String,
    /// `rest:<url>/galata-market`.
    pub market: String,
}

/// What a run needs besides its repositories.
#[derive(Debug, Clone)]
pub struct Tools {
    /// restic.
    pub restic: PathBuf,
    /// nats-server, for the throwaway broker.
    pub nats_server: PathBuf,
    /// galata-tape-rebuild.
    pub tape_rebuild: PathBuf,
    /// The deployment's configuration, whose archive and tape paths are
    /// pointed at the scratch folder for the rebuild.
    pub config: PathBuf,
}

/// restic against one repository, with its own login.
fn restic(
    tools: &Tools,
    repository: &str,
    login: job::Repo,
    args: &[&str],
) -> Result<String, String> {
    let mut env = job::restic_env(login);
    env.push(("RESTIC_REPOSITORY", repository.to_string()));
    env.push(("RESTIC_REST_USERNAME", login.name().to_string()));
    job::restic(&tools.restic, args, &env)
}

/// The day before `now`, as the archive's partitions name it.
pub fn yesterday(now_micros: i64) -> String {
    galata_datawatch::calendar::date_of(now_micros - 86_400_000_000)
}

/// **Step 2**: every segment under the restored record opens and reads.
///
/// Every row is decoded, a bounded piece at a time
/// ([`galata_segments::stream_segment`]): what this holds is a piece, not the
/// segment. Reading each segment whole needed the memory of the record's
/// largest, which for a closed day of order-history answers is most of a
/// gigabyte, and the job's container has two. A segment that fails part-way
/// fails the step as one that does not open does.
pub fn read_record(root: &Path) -> Result<String, String> {
    if !root.is_dir() {
        return Err("the snapshot holds no ledger record".into());
    }
    let (mut segments, mut rows) = (0usize, 0usize);
    for (_, listed) in galata_segments::partitions_listed(root) {
        for (_, path) in listed {
            let unread = |e| format!("segment {} of the record does not read: {e}", segments + 1);
            for piece in galata_segments::stream_segment(&path).map_err(unread)? {
                rows += piece.map_err(unread)?.num_rows();
            }
            segments += 1;
        }
    }
    if segments == 0 {
        return Err("the restored ledger record holds no segment".into());
    }
    Ok(format!("{segments} segments, {rows} rows"))
}

/// A throwaway nats-server with JetStream, stopped when dropped.
struct Throwaway(Child);

impl Drop for Throwaway {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> Result<u16, String> {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .map_err(|e| format!("no port for the throwaway broker: {e}"))
}

/// **Step 3**: the restored state folder rebuilds empty buckets, and each
/// bucket then holds as many keys as the folder's last values.
pub async fn rebuild_buckets(
    state: &Path,
    nats_server: &Path,
    scratch: &Path,
) -> Result<String, String> {
    if !state.is_dir() {
        return Err("the snapshot holds no state folder".into());
    }
    let log = galata_markets::state::StateLog::open(state)?;
    let mut expected = BTreeMap::new();
    for bucket in galata_markets::state::BUCKETS {
        let lines = galata_markets::state::read(state, bucket)?;
        expected.insert(
            bucket.to_string(),
            galata_markets::state::last_values(&lines).len(),
        );
    }
    let port = free_port()?;
    let store = scratch.join("nats");
    std::fs::create_dir_all(&store).map_err(|e| format!("the broker's store: {e}"))?;
    let _broker = Throwaway(
        Command::new(nats_server)
            .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
            .arg(&store)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("the throwaway broker did not start: {e}"))?,
    );
    let url = format!("nats://127.0.0.1:{port}");
    let mut client = None;
    for _ in 0..50 {
        if let Ok(c) = async_nats::connect(&url).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let client = client.ok_or("the throwaway broker did not answer")?;
    galata_broker::streams::apply(&client).await;
    let synced = galata_markets::state::sync(&client, &log).await;
    if let Some(why) = synced.failed {
        return Err(format!("the rebuild failed: {why}"));
    }
    if !synced.differing.is_empty() {
        return Err(format!(
            "{} keys differ after the rebuild",
            synced.differing.len()
        ));
    }
    let js = async_nats::jetstream::new(client);
    let mut said = Vec::new();
    for (bucket, want) in &expected {
        let kv = js
            .get_key_value(bucket)
            .await
            .map_err(|e| format!("{bucket} was not made: {e}"))?;
        let mut keys = kv
            .keys()
            .await
            .map_err(|e| format!("{bucket}'s keys: {e}"))?;
        let mut got = 0usize;
        use futures_util::StreamExt;
        while let Some(key) = keys.next().await {
            key.map_err(|e| format!("{bucket}'s keys: {e}"))?;
            got += 1;
        }
        if got != *want {
            return Err(format!(
                "{bucket}: {got} keys rebuilt, the state folder holds {want}"
            ));
        }
        said.push(format!("{bucket} {got}"));
    }
    Ok(said.join(", "))
}

/// The venues with files in the restored day.
fn venues_in(archive: &Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(archive)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            name.strip_prefix("venue=").map(str::to_string)
        })
        .collect();
    out.sort();
    out
}

/// The deployment's configuration with its archive and tape in scratch.
pub fn scratch_config(
    config: &Path,
    archive: &Path,
    tape: &Path,
    into: &Path,
) -> Result<(), String> {
    let text = std::fs::read_to_string(config).map_err(|e| format!("the configuration: {e}"))?;
    let mut doc: toml::Table = text
        .parse()
        .map_err(|e| format!("the configuration: {e}"))?;
    let paths = doc
        .entry("paths")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .ok_or("the configuration's [paths] is not a table")?;
    paths.insert("archive".into(), archive.display().to_string().into());
    paths.insert("tape".into(), tape.display().to_string().into());
    std::fs::write(into, toml::to_string(&doc).map_err(|e| e.to_string())?)
        .map_err(|e| format!("the scratch configuration: {e}"))
}

/// **The run**, into `scratch`, which it removes afterwards.
pub async fn run(repos: &Repositories, tools: &Tools, scratch: &Path) -> Report {
    let now = job::now_micros();
    let mut report = Report {
        ran_micros: now,
        ..Report::default()
    };
    let outcome = steps(repos, tools, scratch, now, &mut report.steps).await;
    let _ = std::fs::remove_dir_all(scratch);
    match outcome {
        Ok(()) => report.ok = true,
        Err((step, why)) => {
            report.steps.push(Step {
                step: step.clone(),
                ok: false,
                detail: why.clone(),
            });
            report.failed_step = Some(step);
            report.why = Some(why);
        }
    }
    report
}

async fn steps(
    repos: &Repositories,
    tools: &Tools,
    scratch: &Path,
    now: i64,
    done: &mut Vec<Step>,
) -> Result<(), (String, String)> {
    let mut ok = |step: &str, detail: String| {
        done.push(Step {
            step: step.into(),
            ok: true,
            detail,
        })
    };
    let fail = |step: &str| {
        let step = step.to_string();
        move |why: String| (step, why)
    };
    std::fs::create_dir_all(scratch)
        .map_err(|e| ("make the scratch folder".to_string(), e.to_string()))?;

    let step = "restore the records";
    let records = scratch.join("records");
    restic(
        tools,
        &repos.records,
        job::Repo::Records,
        &[
            "restore",
            "latest",
            "--tag",
            "records",
            "--target",
            &records.display().to_string(),
        ],
    )
    .map_err(fail(step))?;
    ok(step, "the latest snapshot".into());

    let step = "read the ledger record";
    let detail = read_record(&records.join("app/var/ledger")).map_err(fail(step))?;
    ok(step, detail);

    let step = "rebuild the buckets";
    let detail = rebuild_buckets(&records.join("app/var/state"), &tools.nats_server, scratch)
        .await
        .map_err(fail(step))?;
    ok(step, detail);

    let step = "restore an archive day";
    let day = yesterday(now);
    let market = scratch.join("market");
    restic(
        tools,
        &repos.market,
        job::Repo::Market,
        &[
            "restore",
            "latest",
            "--tag",
            "market",
            "--target",
            &market.display().to_string(),
            "--include",
            &format!("/app/var/archive/*/*/date={day}"),
        ],
    )
    .map_err(fail(step))?;
    let archive = market.join("app/var/archive");
    let venues = venues_in(&archive);
    let Some(venue) = venues.first() else {
        return Err((
            step.into(),
            format!("the latest snapshot holds no archive for {day}"),
        ));
    };
    ok(step, format!("{day}, {} venue(s)", venues.len()));

    let step = "rebuild its tape";
    let tape = scratch.join("tape");
    std::fs::create_dir_all(&tape).map_err(|e| (step.to_string(), e.to_string()))?;
    let config = scratch.join("config.toml");
    scratch_config(&tools.config, &archive, &tape, &config).map_err(fail(step))?;
    let rebuilt = Command::new(&tools.tape_rebuild)
        .args([venue.as_str(), day.as_str()])
        .env("GALATA_CONFIG", &config)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| {
            (
                step.to_string(),
                format!("galata-tape-rebuild could not be run: {e}"),
            )
        })?;
    if !rebuilt.status.success() {
        // Its own words go to this job's log, never into the report: they
        // may name a path or a key, and the report holds neither.
        let said = last_lines(&rebuilt.stderr);
        if !said.is_empty() {
            eprintln!(
                "galata-restore-test: galata-tape-rebuild {venue} {day} said, at the end:\n{said}"
            );
        }
        return Err((
            step.into(),
            format!(
                "galata-tape-rebuild {venue} {day} {}",
                how_it_ended(rebuilt.status)
            ),
        ));
    }
    ok(step, format!("{venue} {day}"));
    Ok(())
}

/// How many of a failed child's last lines the job's log is given.
const LAST_LINES: usize = 20;

/// How a child that did not succeed ended, for the report: its exit code, or
/// the signal that killed it.
///
/// **A signal is not an exit code.** A child killed by one has none, and
/// "exited None" was all this said of a rebuild the kernel had killed for its
/// memory: the one fact that named the cause was dropped. Signal 9 is said to
/// be what it almost always is here, a container over its limit.
fn how_it_ended(status: std::process::ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exited {code}"),
        (None, Some(9)) => "was killed by signal 9: out of memory, most likely \
             (the job's limit is its line in var/containers.conf)"
            .into(),
        (None, Some(signal)) => format!("was killed by signal {signal}"),
        (None, None) => "ended with no exit code and no signal".into(),
    }
}

/// The last [`LAST_LINES`] lines a child wrote to standard error, for this
/// job's own log. Blank lines are dropped, and bytes that are not UTF-8 are
/// replaced, since a child killed mid-write may leave half a character.
fn last_lines(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    lines[lines.len().saturating_sub(LAST_LINES)..].join("\n")
}

/// Write the report whole.
pub fn write_report(status: &Path, report: &Report) -> Result<(), String> {
    let tmp = status.join(format!(".{REPORT}.tmp"));
    std::fs::write(&tmp, serde_json::to_vec_pretty(report).expect("serialises"))
        .and_then(|()| std::fs::rename(&tmp, status.join(REPORT)))
        .map_err(|e| format!("the report could not be written: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yesterday_is_the_day_before_in_utc() {
        // 2026-12-02T10:00:00Z.
        assert_eq!(yesterday(1_796_205_600_000_000), "2026-12-01");
    }

    #[test]
    fn a_killed_child_is_named_by_its_signal_and_an_exit_by_its_code() {
        use std::os::unix::process::ExitStatusExt;
        use std::process::ExitStatus;
        // A wait status: the signal in the low seven bits, the code above.
        let killed = how_it_ended(ExitStatus::from_raw(9));
        assert!(killed.contains("signal 9") && killed.contains("out of memory"));
        assert_eq!(
            how_it_ended(ExitStatus::from_raw(6)),
            "was killed by signal 6"
        );
        assert_eq!(how_it_ended(ExitStatus::from_raw(1 << 8)), "exited 1");
    }

    #[test]
    fn only_the_last_lines_of_standard_error_are_kept() {
        assert_eq!(last_lines(b""), "");
        assert_eq!(last_lines(b"one\n\n  \ntwo\n"), "one\ntwo");
        let long: String = (1..=LAST_LINES + 5)
            .map(|n| format!("line {n}\n"))
            .collect();
        let kept = last_lines(long.as_bytes());
        assert_eq!(kept.lines().count(), LAST_LINES);
        assert!(
            kept.starts_with("line 6\n") && kept.ends_with(&format!("line {}", LAST_LINES + 5))
        );
        // Half a character, as a child killed mid-write leaves it.
        assert_eq!(last_lines(b"caf\xc3"), "caf\u{fffd}");
    }

    #[test]
    fn an_empty_record_fails_its_step() {
        let d = tempfile::tempdir().unwrap();
        assert!(
            read_record(&d.path().join("absent"))
                .unwrap_err()
                .contains("no ledger record")
        );
        assert!(read_record(d.path()).unwrap_err().contains("no segment"));
    }

    #[test]
    fn the_scratch_configuration_points_the_archive_and_tape_into_scratch() {
        let d = tempfile::tempdir().unwrap();
        let config = d.path().join("c.toml");
        std::fs::write(&config, "[paths]\narchive = \"var/archive\"\ntape = \"var/tape\"\nstatus = \"var/status\"\n\n[venue.hyperliquid]\nx = 1\n").unwrap();
        let into = d.path().join("s.toml");
        scratch_config(
            &config,
            Path::new("/s/archive"),
            Path::new("/s/tape"),
            &into,
        )
        .unwrap();
        let doc: toml::Table = std::fs::read_to_string(&into).unwrap().parse().unwrap();
        assert_eq!(doc["paths"]["archive"].as_str(), Some("/s/archive"));
        assert_eq!(doc["paths"]["tape"].as_str(), Some("/s/tape"));
        assert_eq!(doc["paths"]["status"].as_str(), Some("var/status"));
        assert_eq!(doc["venue"]["hyperliquid"]["x"].as_integer(), Some(1));
    }
}
