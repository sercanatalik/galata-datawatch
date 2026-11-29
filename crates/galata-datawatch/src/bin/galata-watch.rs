//! Judge the record.
//!
//! ```text
//!   galata-watch
//! ```
//!
//! Holds both stores shared while it looks, so a compaction or a replacing
//! rebuild in progress is waited out rather than judged half-done.
//!
//! **Watches the record, not the scheduler.** A missed run shows up as a
//! partition that did not get compacted, which is a fact on disk; watching the
//! scheduler as well would be two witnesses to one event and an argument about
//! which to believe.
//!
//! **Reads and reports. Stops nothing, restarts nothing, deletes nothing.**
//!
//! ```text
//!   0   nothing to report      1   findings
//!   2   bad argument           3   nothing to check
//! ```
//!
//! `3` is separate from `0` for the reason it is in `galata-retain`: *checked
//! and found nothing* and *had nothing to check* are different facts, and the
//! second is what an empty archive looks like when capture has silently
//! stopped.
//!
//! **Every run writes its report** to the status folder, `watch.json`: when it
//! judged, how much it checked, and each finding, a run with nothing to check
//! and one that could not judge included. The deployment's health reads it
//! there (`add-service-health-monitoring`, design D7). The exit code is the
//! same whether or not that write succeeds.

use galata_datawatch::adapters;
use galata_datawatch::config::{Adapters, Config, FileSource};
use galata_datawatch::watch::{self, Thresholds};

const CLEAN: u8 = 0;
const FINDINGS: u8 = 1;
const BAD_ARGUMENT: u8 = 2;
const NOTHING: u8 = 3;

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

fn main() -> std::process::ExitCode {
    // Before anything else: `--check-config` judges a document and exits.
    if let Some(code) = galata_datawatch::config::check_requested(&Resolver) {
        return code;
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match run() {
        Ok(code) => std::process::ExitCode::from(code),
        Err(error) => {
            tracing::error!("{error}");
            std::process::ExitCode::from(FINDINGS)
        }
    }
}

fn run() -> Result<u8, Box<dyn std::error::Error>> {
    if std::env::args().count() > 1 {
        eprintln!("usage: galata-watch\n\nIt reads and reports. It stops nothing.");
        return Ok(BAD_ARGUMENT);
    }

    let config = Config::load(&FileSource::from_env("config/datawatch.toml")?, &Resolver)?;

    // Today by OUR clock and the store's own calendar — the same pair the
    // partitions were named with, so "closed" means the same thing to both.
    let now = galata_datawatch::capture::SystemClock.now_micros();
    let judged = judge(&config, now);

    // The report, whatever happened: a judge that could not judge says so.
    let written = match &judged {
        Ok(report) => report.written(now, &config.paths.archive),
        Err(error) => watch::Written::failed(now, &error.to_string(), &config.paths.archive),
    };
    let file =
        galata_datawatch::capture::StatusFile::named(&config.paths.status, watch::REPORT_NAME);
    match serde_json::to_string_pretty(&written) {
        Ok(json) => {
            if let Err(error) = file.write(&json) {
                tracing::warn!(path = %file.path().display(), %error, "the report was not written");
            }
        }
        Err(error) => tracing::warn!(%error, "the report could not be written out"),
    }
    let report = judged?;

    for finding in &report.findings {
        // A finding, not an alert: the number, the bound and the path.
        tracing::warn!("{finding}");
    }

    if report.had_nothing() {
        tracing::info!(
            root = %config.paths.archive.display(),
            "nothing to check — the archive holds no partitions. An empty archive is what \
             capture having silently stopped looks like"
        );
        return Ok(NOTHING);
    }
    if report.is_clean() {
        tracing::info!(partitions = report.checked, "nothing to report");
        return Ok(CLEAN);
    }
    tracing::warn!(
        findings = report.findings.len(),
        partitions = report.checked,
        "findings"
    );
    Ok(FINDINGS)
}

/// Read the record and judge it, at `now`.
fn judge(config: &Config, now: i64) -> Result<watch::Report, Box<dyn std::error::Error>> {
    let thresholds = Thresholds {
        max_segments_in_closed_partition: config.watch.max_segments_in_closed_partition,
        max_record_age_secs: config.watch.max_record_age_secs,
        max_correlation_target_gap: config.watch.max_correlation_target_gap,
        max_constancy_p: config.watch.max_constancy_p,
        monitor_alarms: config.watch.monitor_alarms,
    };

    if thresholds.is_empty() {
        tracing::info!(
            "no [watch] thresholds are declared, so only structural problems are checked. \
             Numbers are the measurer's and bounds are the operator's"
        );
    }

    let today = galata_datawatch::calendar::date_of(now);

    // **A root that cannot be read is a refusal, not an empty result.** No
    // partitions means nothing to report, which is indistinguishable from a
    // tidy store — so a mistyped path would look healthy for as long as
    // nobody checked.
    galata_segments::scannable(&config.paths.archive)?;
    galata_segments::scannable(&config.paths.tape)?;

    // **Both stores held shared, in the rebuild's order, before a listing.**
    // The nesting and layout checks open and compare segments, and both
    // writers leave a moment where a replacement sits beside what it
    // replaces: compaction before its removals, a replacing rebuild before
    // its own (`a-replacement-never-leaves-a-hole`). Judged in that moment,
    // an unfinished run reads as an interrupted one. Hourly compaction made
    // the moment hourly (`compact-closed-hours`), so the judge waits it out.
    let _archive = hold_or_wait(&config.paths.archive)?;
    let _tape = hold_or_wait(&config.paths.tape)?;

    // Judged per declared venue: each is its own capture process, and one
    // stopping must not hide behind another still writing.
    let venues: Vec<&str> = config.venue.keys().map(String::as_str).collect();
    Ok(watch::watch(
        &config.paths.archive,
        &config.paths.tape,
        &today,
        &thresholds,
        now,
        &venues,
    ))
}

use galata_datawatch::capture::Clock;

/// How long the judge waits for a writer's exclusive hold. A projection has
/// taken 31 minutes under load (2026-09-26); the judge runs hourly and skips
/// an overlapping run, so it may wait up to most of an hour.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(50 * 60);

fn hold_or_wait(
    root: &std::path::Path,
) -> Result<galata_segments::Hold, galata_segments::SegmentError> {
    use galata_segments::Mode;
    match galata_segments::wait(root, Mode::Shared, std::time::Duration::ZERO) {
        Err(galata_segments::SegmentError::Held { .. }) => {
            tracing::info!(root = %root.display(), "a writer holds this root; waiting");
            galata_segments::wait(root, Mode::Shared, PATIENCE)
        }
        taken => taken,
    }
}
