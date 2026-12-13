//! The deployment's health: **one judge of every service's own latest
//! report** (`add-service-health-monitoring`, design D1 to D3).
//!
//! Pure: the reports, the cadences and the time in; each service's state and
//! findings out. It reads no file, no bus and no clock. galata-markets gathers
//! the reports and asks at each request, so a judgement is never itself stale.
//!
//! ```text
//!   service            its report                       allowed age
//!   capture:<venue>    its status, as last published    60 s
//!   ledger:<venue>     ledger-<venue>.json              2 × snapshot_secs + 60 s
//!     its fold         ledger-fold-<venue>.json         2 × events_secs
//!   <any service>      service-<service>.json           judged, not aged
//!   record             watch.json                       2 h
//!   paper              paper.json                       60 s
//! ```
//!
//! **A finding names nothing private.** It is made of service names, account
//! aliases, counts, times and reasons. The reports' other fields may hold an
//! address, an identifier or an amount, and this reads none of them: each
//! report is read through a view that names only what is judged.
//!
//! **Each finding has an identity**, `<service>/<kind>[/<subject>]`, that is
//! the same for as long as the fact holds and differs for a different fact,
//! so whoever alerts on it can say it once.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::calendar::time_of;
use crate::watch::Written;

/// How long capture's status may go unpublished: it publishes every second.
pub const CAPTURE_ALLOWANCE_SECS: i64 = 60;
/// How long after its start, **and after its current connection opened**,
/// capture may hold fewer subscriptions than it declares. Measured on
/// 2026-11-27: a restarted capture held 4 of 27 at 14 s and all 27 within
/// 74 s, so a minute's grace alerted every restart.
///
/// **From the connection too** (`judge-subscriptions-per-connection`):
/// capture hands over to a fresh socket every eight minutes, and its held
/// count starts again at zero on each. Graced from the start alone, every
/// handover read as a shortfall, and one reached Telegram every eight
/// minutes while all 27 delivered.
pub const SUBSCRIBE_GRACE_SECS: i64 = 3 * 60;
/// How long the record's judge's report may age: it runs hourly.
pub const RECORD_ALLOWANCE_SECS: i64 = 2 * 3_600;

/// galata-paper's report (`add-paper-trading`): written every ten seconds.
pub const PAPER_REPORT: &str = "paper.json";

/// How old galata-paper's report may be.
pub const PAPER_ALLOWANCE_SECS: i64 = 60;

/// How far behind the clock the market data galata-paper executes against
/// may be: the market window is fed every second, so two minutes behind is
/// a feed that stopped reaching it.
pub const PAPER_MARKET_BEHIND_SECS: i64 = 120;

/// How long an output may wait for the account stream's acknowledgement.
pub const PAPER_UNPUBLISHED_SECS: i64 = 60;
/// How long a ledger's account stream may stay down before it is a finding:
/// the minute capture's own disconnection is allowed
/// (`add-realtime-account-ledger`, design D7).
pub const STREAM_DOWN_ALLOWANCE_SECS: i64 = 60;
/// The window a restart loop is counted in, and how many starts make one.
pub const RESTART_WINDOW_SECS: i64 = 10 * 60;
/// Starts in [`RESTART_WINDOW_SECS`] that make a loop.
pub const RESTARTS: usize = 3;

const SECOND: i64 = 1_000_000;

/// What the judge is told: each report as its service wrote it, and the
/// configuration's cadences.
#[derive(Debug, Clone, Default)]
pub struct Reports {
    /// Each declared capture's venue, and its latest status if it has
    /// published one.
    pub captures: Vec<(String, Option<serde_json::Value>)>,
    /// Each venue the ledger's accounts name.
    pub ledgers: Vec<LedgerReports>,
    /// Each start record in the status folder.
    pub starts: Vec<serde_json::Value>,
    /// The record's judge's latest report, where there is one.
    pub record: Option<serde_json::Value>,
    /// galata-paper, where it is deployed: its latest report, where it has
    /// written one (`add-paper-trading`).
    pub paper: Option<Option<serde_json::Value>>,
    /// The ledger's snapshot cadence, in seconds.
    pub snapshot_secs: u64,
    /// The ledger's events cadence, in seconds, where it declares one.
    pub events_secs: Option<u64>,
    /// Whether galata-markets follows the algo records, where it is on the bus
    /// (`add-algo-runner`): an algo's token and switch are read from them.
    pub algo_records: Option<AlgoRecords>,
    /// Each venue galata-exec trades (`add-hyperliquid-algo-execution`): its
    /// report and its guard's, where written.
    pub execs: Vec<ExecReports>,
    /// What galata-markets' start made of its state folder, where it has one
    /// (`add-state-backup`): seeded, rebuilt, differing, or failed.
    pub state_sync: Option<serde_json::Value>,
    /// Each backup job's latest report, `backup-<repo>.json`, as the status
    /// folder holds them (`add-state-backup`).
    pub backups: Vec<serde_json::Value>,
    /// How far the backup host's live copy is behind, per bucket or stream,
    /// where galata-markets reads the broker (`add-state-backup`).
    pub backup_copy: Option<Vec<CopyLag>>,
    /// The restore test's latest report, `restore-test.json`, where one has
    /// been written (`add-state-backup`).
    pub restore_test: Option<serde_json::Value>,
}

/// One of the live copy's consumers, as the broker records it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CopyLag {
    /// The bucket's or stream's name.
    pub stream: String,
    /// Changes not yet acknowledged.
    pub unacknowledged: u64,
    /// Since when some have stood unacknowledged, as galata-markets has seen.
    pub behind_since_micros: Option<i64>,
}

/// How long the live copy may hold a change unacknowledged before it is said.
pub const COPY_ALLOWANCE_SECS: i64 = 10 * 60;

/// How old the latest restore test may be before it is said.
pub const RESTORE_TEST_ALLOWANCE_SECS: i64 = 8 * 86_400;

/// The restore test's report's file name in the status folder.
pub const RESTORE_TEST_REPORT: &str = "restore-test.json";

/// A backup's cadence, in seconds, by its job's name: the archive and the
/// records hourly.
pub fn backup_cadence_secs(_repo: &str) -> i64 {
    3_600
}

/// One venue's galata-exec and guard reports.
#[derive(Debug, Clone, Default)]
pub struct ExecReports {
    /// The venue.
    pub venue: String,
    /// `exec-<venue>.json`, where it exists.
    pub exec: Option<serde_json::Value>,
    /// `exec-guard-<venue>.json`, where it exists.
    pub guard: Option<serde_json::Value>,
}

/// How old galata-exec's or its guard's report may be: both rewrite it every
/// five seconds.
pub const EXEC_REPORT_SECS: i64 = 60;

/// How long a hand fill on an algo account, or a guard's cancel, stays said.
pub const EXEC_RECENT_SECS: i64 = 86_400;

/// How long a fill may stand with its owner unknown before it is a finding:
/// galata-exec asks the venue again within seconds, and most settle there.
pub const EXEC_UNDETERMINED_SECS: i64 = 60;
/// How long health states a resync of an algo's position after it happened
/// (`alert-on-algo-resync`): galata-exec's report lists it until its next
/// start, which can be weeks, and a statement that old tells nobody anything.
pub const EXEC_RESYNC_STATED_SECS: i64 = 24 * 3_600;

/// How galata-markets follows the algo records (`add-algo-runner`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AlgoRecords {
    /// Whether it has read the records through and follows their changes.
    pub following: bool,
    /// Since when that has been so.
    pub since_micros: i64,
}

/// How long galata-markets may go without following the algo records before
/// it is said: a start reads them within moments.
pub const ALGO_RECORDS_ALLOWANCE_SECS: i64 = 30;

/// One ledger venue's reports.
#[derive(Debug, Clone, Default)]
pub struct LedgerReports {
    /// The venue.
    pub venue: String,
    /// `ledger-<venue>.json`, where it exists.
    pub status: Option<serde_json::Value>,
    /// `ledger-fold-<venue>.json`, where it exists.
    pub fold: Option<serde_json::Value>,
}

/// How a service stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    /// No finding.
    Well,
    /// Something is wrong, and the service is doing its work.
    Warning,
    /// The service is not doing its work: not reporting, stopped, refused,
    /// restarting or disconnected.
    Down,
}

/// Something wrong, said once: what was observed, against what was expected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// `<service>/<kind>[/<subject>]`: the same while the fact holds.
    pub id: String,
    /// What kind of fact.
    pub kind: String,
    /// What was observed.
    pub observed: String,
    /// What was expected.
    pub expected: String,
    /// Since when, where the report says.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_micros: Option<i64>,
}

/// One service as judged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceHealth {
    /// `capture:<venue>`, `ledger:<venue>`, `record`, or the service a start
    /// record names.
    pub service: String,
    /// The worst of its findings' states.
    pub state: State,
    /// When it last reported, where it has.
    pub reported_at_micros: Option<i64>,
    /// What is wrong, by identity.
    pub findings: Vec<Finding>,
}

/// The deployment as judged at one moment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Judgement {
    /// When it was judged.
    pub at_micros: i64,
    /// The worst service's state.
    pub state: State,
    /// Every service, by name.
    pub services: Vec<ServiceHealth>,
}

// The views: what is judged of each report, and nothing else of it.

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct CaptureView {
    observed_at_micros: Option<i64>,
    started_at_micros: Option<i64>,
    connection: Option<String>,
    /// The current connection's age, as capture states it. **Three states**:
    /// absent from a capture that never wrote it (`None`), `null` while it has
    /// no connection open (`Some(None)`), or its age (`Some(Some(_))`).
    #[serde(deserialize_with = "present")]
    session_age_secs: Option<Option<u64>>,
    subs_held: Option<u64>,
    subs_declared: Option<u64>,
    pairs: Vec<PairView>,
}

/// A field that is present, `null` included: `#[serde(default)]` alone would
/// read a `null` as absent.
fn present<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct PairView {
    last_recv_micros: Option<i64>,
    ticker: Option<String>,
    series: Option<String>,
    state: Option<String>,
}

/// Whether capture states a pair held on its current connection.
fn held_state(state: Option<&str>) -> bool {
    matches!(state, Some("live" | "stale" | "closed"))
}

/// How recently a pair not yet delivering on this connection must have
/// delivered on an earlier one to be judged quiet rather than missing: two
/// of the capture's connections, which it hands over every five or six
/// minutes.
pub const QUIET_DELIVERED_SECS: i64 = 10 * 60;

/// **Pairs waiting on a quiet market**: each pair not yet delivering on this
/// connection that is excused, counted once.
///
/// - Candles whose instrument's `quotes` pair is held
///   (`judge-quiet-candles-as-held`). A candle is pushed on a trade, so a
///   thin market between trades has no bar on a connection that is working;
///   its quotes, on the same socket, show the venue is serving it.
/// - Any pair that delivered on an earlier connection within
///   [`QUIET_DELIVERED_SECS`]. A quote is pushed when the best price moves,
///   and Hyperliquid's thin markets (GBP, 30Y) have gone more than the grace
///   without one after a handover while every pair delivered within two
///   connections (measured 2026-12-03). A pair that never delivered, or not
///   for ten minutes, is still missing.
///
/// A status that states no pair's state excuses none; one that states no
/// connection age excuses nothing by what an earlier connection delivered.
fn quiet_pairs(pairs: &[PairView], connected_at: Option<i64>, observed: i64) -> u64 {
    let quotes_held = |ticker: &str| {
        pairs.iter().any(|q| {
            q.ticker.as_deref() == Some(ticker)
                && q.series.as_deref() == Some("quotes")
                && held_state(q.state.as_deref())
        })
    };
    let delivered_before = |p: &PairView| {
        matches!((p.last_recv_micros, connected_at), (Some(recv), Some(connected))
            if recv < connected && observed - recv <= QUIET_DELIVERED_SECS * SECOND)
    };
    pairs
        .iter()
        .filter(|p| matches!(p.state.as_deref(), Some("notsubscribed" | "not_subscribed")))
        .filter(|p| {
            (p.series.as_deref() == Some("candles") && p.ticker.as_deref().is_some_and(quotes_held))
                || delivered_before(p)
        })
        .count() as u64
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct LedgerView {
    at_micros: Option<i64>,
    accounts: BTreeMap<String, AccountView>,
    held_until_micros: Option<i64>,
    stopped: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct AccountView {
    polled: bool,
    answered_micros: BTreeMap<String, i64>,
    key_expires_micros: Option<i64>,
    key_warning: Option<String>,
    stream_connected: Option<bool>,
    stream_connected_micros: Option<i64>,
    stream_down_micros: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct FoldView {
    at_micros: Option<i64>,
    unread: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct StartsView {
    service: String,
    starts: Vec<StartView>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct StartView {
    at_micros: i64,
    outcome: String,
    reason: Option<String>,
}

fn read<T: for<'de> Deserialize<'de> + Default>(document: &serde_json::Value) -> T {
    T::deserialize(document).unwrap_or_default()
}

/// One service's findings, gathered.
struct Judged {
    reported_at_micros: Option<i64>,
    findings: Vec<(State, Finding)>,
}

impl Judged {
    fn at(reported_at_micros: Option<i64>) -> Judged {
        Judged {
            reported_at_micros,
            findings: Vec::new(),
        }
    }

    fn say(
        &mut self,
        state: State,
        id: String,
        kind: &str,
        observed: String,
        expected: String,
        since_micros: Option<i64>,
    ) {
        self.findings.push((
            state,
            Finding {
                id,
                kind: kind.to_string(),
                observed,
                expected,
                since_micros,
            },
        ));
    }
}

/// A report older than its allowance, or none at all.
fn aged(
    judged: &mut Judged,
    service: &str,
    reported: Option<i64>,
    allowance_secs: i64,
    now: i64,
    state: State,
) {
    match reported {
        None => judged.say(
            state,
            format!("{service}/never-reported"),
            "never-reported",
            format!("{service} has never reported"),
            format!("a report at least every {allowance_secs} s"),
            None,
        ),
        Some(at) if now - at > allowance_secs * SECOND => judged.say(
            state,
            format!("{service}/not-reporting"),
            "not-reporting",
            format!(
                "{service} last reported at {}, {} s ago",
                time_of(at),
                (now - at) / SECOND
            ),
            format!("a report at least every {allowance_secs} s"),
            Some(at),
        ),
        Some(_) => {}
    }
}

fn capture(venue: &str, status: Option<&serde_json::Value>, now: i64) -> (String, Judged) {
    let service = format!("capture:{venue}");
    let view: CaptureView = status.map(read).unwrap_or_default();
    let reported = status.and(view.observed_at_micros);
    let mut judged = Judged::at(reported);
    aged(
        &mut judged,
        &service,
        reported,
        CAPTURE_ALLOWANCE_SECS,
        now,
        State::Down,
    );
    let Some(observed) = reported else {
        return (service, judged);
    };
    // Capture states that it is down, not since when: down, with nothing
    // received in the minute before it said so, is down for a minute at least.
    if view.connection.as_deref() == Some("down") {
        let newest = view.pairs.iter().filter_map(|p| p.last_recv_micros).max();
        if newest.is_none_or(|n| observed - n > CAPTURE_ALLOWANCE_SECS * SECOND) {
            judged.say(
                State::Down,
                format!("{service}/disconnected"),
                "disconnected",
                match newest {
                    Some(n) => format!(
                        "{service} is disconnected; it last received at {}",
                        time_of(n)
                    ),
                    None => format!("{service} is disconnected and has received nothing"),
                },
                "a connection delivering".into(),
                newest,
            );
        }
    }
    // A capture just started, or just connected again, is still
    // subscribing: short is a finding only past the grace from both, as down
    // is only past a minute. With no connection open there is nothing to
    // subscribe on; that is the disconnected finding's to say.
    let started_settled = view
        .started_at_micros
        .is_none_or(|started| observed - started > SUBSCRIBE_GRACE_SECS * SECOND);
    let connection_settled = match view.session_age_secs {
        // An older capture, which never stated its connection's age.
        None => true,
        Some(None) => false,
        Some(Some(age)) => i64::try_from(age).is_ok_and(|age| age > SUBSCRIBE_GRACE_SECS),
    };
    // When this connection opened, where the capture states its age.
    let connected_at = match view.session_age_secs {
        Some(Some(age)) => i64::try_from(age)
            .ok()
            .and_then(|age| age.checked_mul(SECOND))
            .map(|age| observed - age),
        _ => None,
    };
    if let (Some(held), Some(declared)) = (view.subs_held, view.subs_declared)
        && held + quiet_pairs(&view.pairs, connected_at, observed) < declared
        && started_settled
        && connection_settled
    {
        judged.say(
            State::Warning,
            format!("{service}/subscriptions"),
            "subscriptions",
            format!("{service} holds {held} subscriptions of {declared} declared"),
            format!("all {declared} held"),
            None,
        );
    }
    (service, judged)
}

fn ledger(
    reports: &LedgerReports,
    snapshot_secs: u64,
    events_secs: Option<u64>,
    now: i64,
) -> (String, Judged) {
    let service = format!("ledger:{}", reports.venue);
    let view: LedgerView = reports.status.as_ref().map(read).unwrap_or_default();
    let reported = reports.status.as_ref().and(view.at_micros);
    let mut judged = Judged::at(reported);
    let snapshot = snapshot_secs as i64;
    // The latest report while it is within its allowance. What a report says
    // of the accounts and the fold is judged against that report's own time,
    // and only while the ledger still reports: a stopped ledger is one fact,
    // not one more per account and one for its fold. Measured: a ledger
    // stopped by an uninstall at 14:30 read as four silent accounts and a
    // silent fold at 14:37, and as not reporting only at 14:42 (its clean
    // stop wrote its status once more).
    let live = reported.filter(|at| now - at <= (2 * snapshot + 60) * SECOND);

    // Stopped is the fact; that it no longer reports follows from it.
    if let Some(reason) = &view.stopped {
        judged.say(
            State::Down,
            format!("{service}/stopped"),
            "stopped",
            format!("{service} stopped: {reason}"),
            "a ledger running".into(),
            reported,
        );
    } else {
        aged(
            &mut judged,
            &service,
            reported,
            2 * snapshot + 60,
            now,
            State::Down,
        );
    }
    if let Some(until) = view.held_until_micros
        && until > now
    {
        judged.say(
            State::Warning,
            format!("{service}/held"),
            "held",
            format!(
                "{service} is held for a rate refusal until {}",
                time_of(until)
            ),
            "no hold".into(),
            None,
        );
    }
    for (alias, account) in &view.accounts {
        if let Some(warning) = &account.key_warning {
            judged.say(
                State::Warning,
                format!("{service}/key-expiry/{alias}"),
                "key-expiry",
                match account.key_expires_micros {
                    Some(at) => format!("{service} `{alias}`: {warning} (expires {})", time_of(at)),
                    None => format!("{service} `{alias}`: {warning}"),
                },
                "a session key with more than its warning's days left".into(),
                account.key_expires_micros,
            );
        }
        // **Its account stream, down past the minute.** Measured against now,
        // not the report's time: the ledger writes its status the moment the
        // stream closes and the moment it connects again, so the report says
        // which it is; while the ledger still reports, how long it has been
        // down is now's question. The REST reads go on meanwhile, so it warns.
        if account.stream_connected == Some(false)
            && live.is_some()
            && view.stopped.is_none()
            && let Some(down) = account.stream_down_micros
            && now - down > STREAM_DOWN_ALLOWANCE_SECS * SECOND
        {
            judged.say(
                State::Warning,
                format!("{service}/stream-down/{alias}"),
                "stream-down",
                format!(
                    "{service} `{alias}`'s account stream is down since {}; last connected {}",
                    time_of(down),
                    account
                        .stream_connected_micros
                        .map_or("never".to_string(), |at| format!("at {}", time_of(at)))
                ),
                format!("a stream reconnected within {STREAM_DOWN_ALLOWANCE_SECS} s"),
                account.stream_connected_micros,
            );
        }
        // Only an account that has answered and was still polled: one just
        // bound has not been asked yet.
        if account.polled
            && let Some(at) = live
            && let Some(last) = account.answered_micros.values().max().copied()
            && view.stopped.is_none()
            && at - last > 2 * snapshot * SECOND
        {
            judged.say(
                State::Warning,
                format!("{service}/no-answer/{alias}"),
                "no-answer",
                format!(
                    "{service} `{alias}` last answered at {}, {} s before the ledger's report at {}",
                    time_of(last),
                    (at - last) / SECOND,
                    time_of(at)
                ),
                format!("an answer at least every {} s", 2 * snapshot),
                Some(last),
            );
        }
    }
    if let Some(events) = events_secs
        && let Some(status_at) = live
        && view.stopped.is_none()
    {
        let fold: FoldView = reports.fold.as_ref().map(read).unwrap_or_default();
        let folded = reports.fold.as_ref().and(fold.at_micros);
        let allowance = 2 * events as i64;
        if let Some(at) = folded
            && status_at - at > allowance * SECOND
        {
            judged.say(
                State::Warning,
                format!("{service}/fold-not-reporting"),
                "fold-not-reporting",
                format!(
                    "{service}'s fold last reported at {}, {} s before the ledger's report at {}",
                    time_of(at),
                    (status_at - at) / SECOND,
                    time_of(status_at)
                ),
                format!("a fold report at least every {allowance} s"),
                Some(at),
            );
        }
        for alias in &fold.unread {
            judged.say(
                State::Warning,
                format!("{service}/fold-unread/{alias}"),
                "fold-unread",
                format!("{service}'s fold could not read `{alias}`'s record"),
                "every polled account folded".into(),
                folded,
            );
        }
    }
    (service, judged)
}

fn starts(document: &serde_json::Value, now: i64, judged: &mut BTreeMap<String, Judged>) {
    let view: StartsView = read(document);
    if view.service.is_empty() {
        return;
    }
    let service = view.service.clone();
    let entry = judged
        .entry(service.clone())
        .or_insert_with(|| Judged::at(None));
    let Some(latest) = view.starts.iter().max_by_key(|s| s.at_micros) else {
        return;
    };
    if latest.outcome == "refused" {
        entry.say(
            State::Down,
            format!("{service}/refused"),
            "refused",
            format!(
                "{service} was refused at its last start, at {}: {}",
                time_of(latest.at_micros),
                latest.reason.as_deref().unwrap_or("no reason given")
            ),
            "a service its launcher starts".into(),
            Some(latest.at_micros),
        );
    }
    let recent = view
        .starts
        .iter()
        .filter(|s| now - s.at_micros <= RESTART_WINDOW_SECS * SECOND && s.at_micros <= now)
        .count();
    if recent >= RESTARTS {
        entry.say(
            State::Down,
            format!("{service}/restarting"),
            "restarting",
            format!(
                "{service} started {recent} times in ten minutes; the latest was {}",
                latest.outcome
            ),
            format!("fewer than {RESTARTS} starts in ten minutes"),
            Some(latest.at_micros),
        );
    }
}

/// FNV-1a, for a stable identity of a fact that has no name of its own.
fn fnv(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}")
}

fn record(document: Option<&serde_json::Value>, now: i64) -> Judged {
    let written: Option<Written> = document.and_then(|d| Written::deserialize(d).ok());
    let reported = written.as_ref().map(|w| w.judged_at_micros);
    let mut judged = Judged::at(reported);
    aged(
        &mut judged,
        "record",
        reported,
        RECORD_ALLOWANCE_SECS,
        now,
        State::Down,
    );
    for finding in written.iter().flat_map(|w| &w.findings) {
        // Identified by where and against what bound: the number observed
        // changes from one run to the next while the fact stays the same.
        judged.say(
            State::Warning,
            format!(
                "record/finding/{}",
                fnv(&format!("{}\n{}", finding.at, finding.expected))
            ),
            "record",
            format!("{} — {}", finding.observed, finding.at),
            finding.expected.clone(),
            None,
        );
    }
    judged
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct PaperView {
    at_micros: Option<i64>,
    caught_up: Option<bool>,
    market_micros: Option<i64>,
    unpublished: Option<u64>,
    unpublished_since_micros: Option<i64>,
}

/// **galata-paper** (`add-paper-trading`): reporting, caught up, executing
/// against market data that still arrives, and its outputs acknowledged.
fn paper(document: Option<&serde_json::Value>, now: i64) -> Judged {
    let view: PaperView = document.map(read).unwrap_or_default();
    let reported = document.and(view.at_micros);
    let mut judged = Judged::at(reported);
    aged(
        &mut judged,
        "paper",
        reported,
        PAPER_ALLOWANCE_SECS,
        now,
        State::Down,
    );
    if reported.is_none() {
        return judged;
    }
    if view.caught_up == Some(false) {
        judged.say(
            State::Warning,
            "paper/catching-up".into(),
            "catching-up",
            "galata-paper is replaying the market window and reads no paper order yet".into(),
            "caught up, reading paper orders".into(),
            None,
        );
    }
    if let Some(market) = view.market_micros
        && now - market > PAPER_MARKET_BEHIND_SECS * SECOND
    {
        judged.say(
            State::Warning,
            "paper/market-behind".into(),
            "market-behind",
            format!(
                "the newest market data galata-paper executed against is from {}, {} s ago",
                time_of(market),
                (now - market) / SECOND
            ),
            format!("market data within {PAPER_MARKET_BEHIND_SECS} s"),
            Some(market),
        );
    }
    if let (Some(n), Some(since)) = (view.unpublished, view.unpublished_since_micros)
        && n > 0
        && now - since > PAPER_UNPUBLISHED_SECS * SECOND
    {
        judged.say(
            State::Warning,
            "paper/unpublished".into(),
            "unpublished",
            format!(
                "{n} paper account messages wait for the account stream since {}",
                time_of(since)
            ),
            format!("each acknowledged within {PAPER_UNPUBLISHED_SECS} s"),
            Some(since),
        );
    }
    judged
}

/// galata-markets, by how it follows the algo records: an algo's token is
/// refused and its switch unread while it does not.
fn algo_records(records: AlgoRecords, now: i64) -> Judged {
    let mut judged = Judged::at(None);
    if !records.following && now - records.since_micros > ALGO_RECORDS_ALLOWANCE_SECS * SECOND {
        judged.say(
            State::Warning,
            "markets/algo-records".into(),
            "algo-records",
            format!(
                "galata-markets has not followed the algo records since {}",
                time_of(records.since_micros)
            ),
            format!("followed within {ALGO_RECORDS_ALLOWANCE_SECS} s of a start"),
            Some(records.since_micros),
        );
    }
    judged
}

/// **galata-exec of one venue** (`service-health`, "galata-exec's state is
/// judged" and "Distrust of an algo account is judged").
fn exec(reports: &ExecReports, now: i64) -> (String, Judged) {
    let venue = &reports.venue;
    let service = format!("exec:{venue}");
    let ms = |v: &serde_json::Value| v.as_i64().map(|m| m * 1_000);
    let beat = reports.exec.as_ref().and_then(|r| ms(&r["heartbeat_ms"]));
    let mut judged = Judged::at(beat);
    // **A start refused** (`add-derive-algo-execution`): galata-exec wrote why
    // as it stopped. The reason names aliases, scopes and universes, never a
    // key or an address.
    if let Some(why) = reports
        .exec
        .as_ref()
        .and_then(|r| r["start_refused"].as_str())
    {
        judged.say(
            State::Down,
            format!("{service}/start-refused"),
            "start-refused",
            format!("galata-exec refused to start: {why}"),
            "every start check passed".into(),
            beat,
        );
        return (service, judged);
    }
    if beat.is_none_or(|b| now - b > EXEC_REPORT_SECS * SECOND) {
        judged.say(
            State::Down,
            format!("{service}/not-reporting"),
            "not-reporting",
            match beat {
                Some(b) => format!("galata-exec last said it was alive at {}", time_of(b)),
                None => "galata-exec has written no report".into(),
            },
            format!("a heartbeat within {EXEC_REPORT_SECS} s"),
            beat,
        );
        return (service, judged);
    }
    let report = reports.exec.as_ref().expect("a heartbeat");
    if report["wallet_warn"] == true {
        let until = ms(&report["wallet_valid_until_ms"]);
        judged.say(
            State::Warning,
            format!("{service}/wallet-expiring"),
            "wallet-expiring",
            format!(
                "galata-exec's API wallet expires at {}",
                until.map_or("an unstated time".into(), time_of)
            ),
            "a wallet approved again before it expires".into(),
            until,
        );
    }
    // Derive's session key (`add-derive-algo-execution`): its expiry near, or
    // its last check failed. Neither names the key.
    if report["key_warn"] == true {
        let until = ms(&report["key_expiry_ms"]);
        let days = report["key_days_left"].as_u64();
        judged.say(
            State::Warning,
            format!("{service}/key-expiring"),
            "key-expiring",
            format!(
                "galata-exec's session key expires in {} days, at {}",
                days.map_or("an unstated number of".into(), |d| d.to_string()),
                until.map_or("an unstated time".into(), time_of)
            ),
            "a session key registered again before it expires".into(),
            until,
        );
    }
    if let Some(why) = report["key_refused"].as_str() {
        judged.say(
            State::Warning,
            format!("{service}/key-refused"),
            "key-refused",
            format!(
                "galata-exec's session key no longer passes its check: {why}. New orders are \
                 refused; cancels are sent"
            ),
            "a key holding order-entry scopes alone, for the declared subaccounts".into(),
            None,
        );
    }
    for (alias, a) in report["accounts"].as_object().into_iter().flatten() {
        // Derive's MMP, by currency: frozen, or no limit set. Either stops
        // new orders in the currency; a frozen one waits for the owner.
        for (currency, state) in a["mmp"].as_object().into_iter().flatten() {
            let (id, detail, expected) = match state.as_str() {
                Some("frozen") => (
                    "mmp-frozen",
                    format!(
                        "{currency} is frozen by MMP on {alias}: its MMP orders were cancelled \
                         and no new {currency} order is sent"
                    ),
                    "the owner's reset, once the cause is understood",
                ),
                Some("unset") => (
                    "mmp-unset",
                    format!(
                        "{alias} trades {currency} and the venue states no MMP limit for it: no \
                         new {currency} order is sent"
                    ),
                    "an MMP limit set by the owner for every traded currency",
                ),
                _ => continue,
            };
            judged.say(
                State::Warning,
                format!("{service}/{id}/{alias}/{currency}"),
                id,
                detail,
                expected.into(),
                None,
            );
        }
        if let Some(at) = ms(&a["last_lapse"]["at_ms"])
            && now - at <= EXEC_RECENT_SECS * SECOND
        {
            let lapse = &a["last_lapse"];
            judged.say(
                State::Warning,
                format!("{service}/lapsed/{alias}"),
                "lapsed",
                format!(
                    "on {alias}, the algo order {} on {} lapsed at {}: {}",
                    lapse["label"].as_str().unwrap_or("of an unstated label"),
                    lapse["instrument"]
                        .as_str()
                        .unwrap_or("an unstated instrument"),
                    time_of(at),
                    lapse["why"]
                        .as_str()
                        .unwrap_or("its renewal was not sent before its expiry")
                ),
                "every order the algo keeps renewed before its signature expires".into(),
                Some(at),
            );
        }
        if a["halted"] == true {
            let at = a["halted_at_micros"].as_i64();
            judged.say(
                State::Warning,
                format!("{service}/halted/{alias}"),
                "halted",
                format!(
                    "{alias} is halted, by {} at {}: its algo orders are cancelled and none is taken",
                    a["halted_by"].as_str().unwrap_or("an unstated client"),
                    at.map_or("an unstated time".into(), time_of)
                ),
                "trading, or resumed by the operator".into(),
                at,
            );
        }
        if let Some(until) = ms(&a["deadline_until_ms"])
            && until < now
        {
            judged.say(
                State::Warning,
                format!("{service}/deadline-lapsed/{alias}"),
                "deadline-lapsed",
                format!(
                    "{alias}'s venue deadline fell due at {} and was not renewed",
                    time_of(until)
                ),
                "renewed every 20 s".into(),
                Some(until),
            );
        }
        if a["window_rebuilt"] == false && !a["window_unbuilt"].is_null() {
            judged.say(
                State::Warning,
                format!("{service}/unbuilt/{alias}"),
                "unbuilt",
                format!(
                    "{alias}'s strategy window is not rebuilt: {}",
                    a["window_unbuilt"].as_str().unwrap_or_default()
                ),
                "rebuilt at galata-exec's start; new orders are refused until it is".into(),
                None,
            );
        }
        for coin in a["mismatched"].as_array().into_iter().flatten() {
            let coin = coin.as_str().unwrap_or_default();
            judged.say(
                State::Warning,
                format!("{service}/mismatched/{alias}/{coin}"),
                "mismatched",
                format!("on {alias}, the algos' {coin} positions do not sum to the venue's"),
                "the sum of the strategies' positions equal to the venue's; new orders on it are refused until then".into(),
                None,
            );
        }
        // **What the hand holds on an algo account is stated, and is no
        // fault** (`adopt-hand-positions-on-algo-accounts`): it lowers no
        // state, and stands for as long as the hand holds the coin.
        for coin in a["hand"].as_array().into_iter().flatten() {
            let coin = coin.as_str().unwrap_or_default();
            let adopted = a["adoptions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|x| x["coin"] == coin)
                .filter_map(|x| ms(&x["at_ms"]))
                .max();
            judged.say(
                State::Well,
                format!("{service}/adopted/{alias}/{coin}"),
                "adopted",
                match adopted {
                    Some(at) => format!(
                        "on {alias}, a {coin} position no algo holds was adopted as the hand's at {}: no order was sent",
                        time_of(at)
                    ),
                    None => format!(
                        "on {alias}, the hand holds a {coin} position beside the algos': no order was sent"
                    ),
                },
                "nothing to do: the algos trade the coin beside it".into(),
                adopted,
            );
        }
        // **An algo's position set to the venue's is stated, and is no
        // fault** (`alert-on-algo-resync`): a hand trade in a coin only that
        // algo trades became the algo's. The newest resync of each algo's
        // coin is one statement, its identity ending in that resync's time,
        // so several fills of one hand order are one statement and a later
        // hand trade is a new one. It stands while the report lists it and
        // for a day at most. A report from before the field states none.
        let mut newest: BTreeMap<(&str, &str), (i64, &str)> = BTreeMap::new();
        for x in a["resyncs"].as_array().into_iter().flatten() {
            let (Some(algo), Some(coin), Some(at_ms)) =
                (x["algo"].as_str(), x["coin"].as_str(), x["at_ms"].as_i64())
            else {
                continue;
            };
            let by = x["by"].as_str().unwrap_or_default();
            let last = newest.entry((algo, coin)).or_insert((at_ms, by));
            if at_ms > last.0 {
                *last = (at_ms, by);
            }
        }
        for ((algo, coin), (at_ms, by)) in newest {
            let at = at_ms * 1_000;
            if now - at > EXEC_RESYNC_STATED_SECS * SECOND {
                continue;
            }
            judged.say(
                State::Well,
                format!("{service}/resynced/{alias}/{coin}/{at_ms}"),
                "resynced",
                format!(
                    "on {alias}, {algo}'s {coin} position was set to the venue's after {} at {}: no order was sent",
                    if by == "adoption" {
                        "a difference was adopted"
                    } else {
                        "a hand fill"
                    },
                    time_of(at)
                ),
                format!("nothing to do: {algo} trades on from the venue's position"),
                Some(at),
            );
        }
        // **A fill whose owner the venue has not stated yet**
        // (`reattribute-unanswered-algo-fills`): held with the hand's while
        // galata-exec asks again. Nothing for its first minute; a warning
        // of its own from then, apart from a fill known to be no algo's. A
        // report from before the field states none.
        for (coin, at) in a["undetermined"].as_object().into_iter().flatten() {
            let Some(at) = ms(at) else { continue };
            if now - at < EXEC_UNDETERMINED_SECS * SECOND {
                continue;
            }
            judged.say(
                State::Warning,
                format!("{service}/undetermined-fill/{alias}/{coin}"),
                "undetermined-fill",
                format!(
                    "a fill on {alias} in {coin} at {} is not yet known to be an algo's or the hand's: the venue is still being asked",
                    time_of(at)
                ),
                "the venue saying whose each fill's order is, within a minute".into(),
                Some(at),
            );
        }
        for (coin, at) in a["no_algo_fills"].as_object().into_iter().flatten() {
            let Some(at) = ms(at) else { continue };
            if now - at > EXEC_RECENT_SECS * SECOND {
                continue;
            }
            judged.say(
                State::Warning,
                format!("{service}/no-algo-fill/{alias}/{coin}"),
                "no-algo-fill",
                format!(
                    "a fill on {alias} in {coin} at {} is no algo's",
                    time_of(at)
                ),
                "every fill on an algo account placed by an algo".into(),
                Some(at),
            );
        }
    }
    (service, judged)
}

/// **The guard of one venue's galata-exec**: reporting, and whether it has
/// had to cancel.
fn exec_guard(reports: &ExecReports, now: i64) -> (String, Judged) {
    let service = format!("exec-guard:{}", reports.venue);
    let checked = reports
        .guard
        .as_ref()
        .and_then(|r| r["checked_ms"].as_i64())
        .map(|m| m * 1_000);
    let mut judged = Judged::at(checked);
    // **The Derive guard refused to start** (`add-derive-algo-execution`):
    // why, as it wrote it while stopping.
    if let Some(why) = reports
        .guard
        .as_ref()
        .and_then(|r| r["start_refused"].as_str())
    {
        judged.say(
            State::Down,
            format!("{service}/start-refused"),
            "start-refused",
            format!("the guard refused to start: {why}"),
            "every start check passed".into(),
            checked,
        );
        return (service, judged);
    }
    if checked.is_none_or(|c| now - c > EXEC_REPORT_SECS * SECOND) {
        judged.say(
            State::Down,
            format!("{service}/not-reporting"),
            "not-reporting",
            match checked {
                Some(c) => format!("the guard last checked at {}", time_of(c)),
                None => "the guard has written no report".into(),
            },
            format!("a check within {EXEC_REPORT_SECS} s"),
            checked,
        );
        // What its last report states still stands while it is silent: a
        // cancellation it made is not undone by a gap, so its finding keeps
        // its identity across one instead of going and coming back as new.
        if reports.guard.is_none() {
            return (service, judged);
        }
    }
    let guard = reports.guard.as_ref().expect("checked");
    if let Some(cancelled) = guard["last_cancelled"].as_array()
        && let (Some(at), Some(n)) = (
            cancelled.first().and_then(|v| v.as_i64()),
            cancelled.get(1).and_then(|v| v.as_u64()),
        )
        && now - at * 1_000 <= EXEC_RECENT_SECS * SECOND
    {
        judged.say(
            State::Warning,
            format!("{service}/cancelled"),
            "cancelled",
            format!(
                "galata-exec's heartbeat stopped, and the guard cancelled {n} orders at {}",
                time_of(at * 1_000)
            ),
            "galata-exec alive, and nothing for the guard to cancel".into(),
            Some(at * 1_000),
        );
    }
    // Derive's guard (`add-derive-algo-execution`): a cancel-all the venue
    // refused, by alias with the venue's reason, and its own key. A
    // Hyperliquid guard's report states none of these.
    for (alias, refused) in guard["refused"].as_object().into_iter().flatten() {
        let at = refused[0].as_i64().map(|m| m * 1_000);
        if at.is_some_and(|a| now - a > EXEC_RECENT_SECS * SECOND) {
            continue;
        }
        judged.say(
            State::Warning,
            format!("{service}/cancel-all-refused/{alias}"),
            "cancel-all-refused",
            format!(
                "the guard's cancel-all for {alias} was refused at {}: {}",
                at.map_or("an unstated time".into(), time_of),
                refused[1].as_str().unwrap_or("for an unstated reason")
            ),
            "every cancel-all the guard sends accepted".into(),
            at,
        );
    }
    if let Some(why) = guard["key_refused"].as_str() {
        judged.say(
            State::Warning,
            format!("{service}/key-refused"),
            "key-refused",
            format!("the guard's session key no longer passes its check: {why}"),
            "a key limited to the declared subaccounts".into(),
            None,
        );
    }
    if let Some(why) = guard["key_unchecked"].as_str() {
        judged.say(
            State::Warning,
            format!("{service}/key-unchecked"),
            "key-unchecked",
            format!("the guard's session key could not be checked: {why}"),
            "the venue answering the guard's key check".into(),
            None,
        );
    }
    if guard["key_warn"] == true {
        let until = guard["key_expiry_ms"].as_i64().map(|m| m * 1_000);
        judged.say(
            State::Warning,
            format!("{service}/key-expiring"),
            "key-expiring",
            format!(
                "the guard's session key expires in {} days, at {}",
                guard["key_days_left"]
                    .as_u64()
                    .map_or("an unstated number of".into(), |d| d.to_string()),
                until.map_or("an unstated time".into(), time_of)
            ),
            "a session key registered again before it expires".into(),
            until,
        );
    }
    (service, judged)
}
/// **galata-markets' state folder against the broker's buckets**
/// (`bus-state-export`): a start that could not compare them, buckets rebuilt
/// from the folder, and each key the two disagree on.
fn state_sync(sync: &serde_json::Value, judged: &mut Judged) {
    if let Some(why) = sync["failed"].as_str() {
        judged.say(
            State::Warning,
            "markets/state-unsynced".into(),
            "state-unsynced",
            format!("galata-markets could not compare its state folder with the buckets at its start: {why}"),
            "compared at each start".into(),
            None,
        );
    }
    if let Some(rebuilt) = sync["rebuilt"].as_object()
        && !rebuilt.is_empty()
    {
        judged.say(
            State::Warning,
            "markets/state-rebuilt".into(),
            "state-rebuilt",
            format!(
                "the broker's buckets were empty and were rebuilt from the state folder ({}); \
                 no algo token is accepted until the operator replaces each",
                rebuilt
                    .iter()
                    .map(|(b, n)| format!("{b} {n}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            "each algo's token replaced after a rebuild".into(),
            None,
        );
    }
    for key in sync["differing"].as_array().into_iter().flatten() {
        let key = key.as_str().unwrap_or_default();
        judged.say(
            State::Warning,
            format!("markets/state-differs/{key}"),
            "state-differs",
            format!("{key} holds one value in the broker's bucket and another in the state folder; neither is overwritten"),
            "the bucket and the state folder alike".into(),
            None,
        );
    }
}

/// **A backup job's report** (`offsite-backup`): its last success older than
/// twice its cadence plus an hour, or none, is a finding naming the last
/// success and the last failure.
fn backup(report: &serde_json::Value, now: i64) -> (String, Judged) {
    let repo = report["repo"].as_str().unwrap_or("unknown").to_string();
    let service = format!("backup:{repo}");
    let repository = report["repository"].as_str().unwrap_or(&repo).to_string();
    let written = report["written_micros"].as_i64();
    let success = report["last_success_micros"].as_i64();
    let mut judged = Judged::at(written);
    let allowance = 2 * backup_cadence_secs(&repo) + 3_600;
    let failure = report["last_failure"]
        .as_array()
        .and_then(|f| Some((f.first()?.as_i64()?, f.get(1)?.as_str()?.to_string())));
    let last_failure = match &failure {
        Some((at, why)) => format!("; last failure {}s ago: {why}", (now - at) / SECOND),
        None => String::new(),
    };
    let stale = match success {
        Some(at) => (now - at >= allowance * SECOND).then(|| {
            format!(
                "{repository}'s last backup succeeded {}s ago{last_failure}",
                (now - at) / SECOND
            )
        }),
        None => Some(format!(
            "{repository} has never been backed up{last_failure}"
        )),
    };
    if let Some(observed) = stale {
        judged.say(
            State::Down,
            format!("{service}/stale"),
            "backup-stale",
            observed,
            format!("a successful backup within {}s", allowance),
            success.or(written),
        );
    }
    (service, judged)
}

/// **The live copy on the backup host**: a bucket or stream with changes
/// unacknowledged for longer than [`COPY_ALLOWANCE_SECS`].
fn backup_copy(lags: &[CopyLag], now: i64) -> Judged {
    let mut judged = Judged::at(None);
    for lag in lags {
        let Some(since) = lag.behind_since_micros else {
            continue;
        };
        if lag.unacknowledged > 0 && now - since > COPY_ALLOWANCE_SECS * SECOND {
            judged.say(
                State::Down,
                format!("backup:copy/behind/{}", lag.stream),
                "backup-copy-behind",
                format!(
                    "the backup host's copy of {} has {} change(s) unacknowledged for {}s",
                    lag.stream,
                    lag.unacknowledged,
                    (now - since) / SECOND
                ),
                format!("each change copied within {COPY_ALLOWANCE_SECS}s"),
                Some(since),
            );
        }
    }
    judged
}

/// **The restore test**: its latest run failed, naming the step, or ran more
/// than [`RESTORE_TEST_ALLOWANCE_SECS`] ago.
fn restore_test(report: &serde_json::Value, now: i64) -> Judged {
    let ran = report["ran_micros"].as_i64();
    let mut judged = Judged::at(ran);
    if report["ok"].as_bool() != Some(true) {
        let step = report["failed_step"].as_str().unwrap_or("unknown");
        let why = report["why"].as_str().unwrap_or("");
        judged.say(
            State::Warning,
            "backup:restore-test/failed".into(),
            "restore-test-failed",
            format!("the latest restore test failed at {step}: {why}"),
            "the latest restore test passed".into(),
            ran,
        );
    }
    if ran.is_none_or(|at| now - at > RESTORE_TEST_ALLOWANCE_SECS * SECOND) {
        judged.say(
            State::Warning,
            "backup:restore-test/stale".into(),
            "restore-test-stale",
            match ran {
                Some(at) => format!("the latest restore test ran {}s ago", (now - at) / SECOND),
                None => "the restore test's report states no run".into(),
            },
            format!("a restore test within {RESTORE_TEST_ALLOWANCE_SECS}s"),
            ran,
        );
    }
    judged
}

/// Judge the deployment at `now_micros`.
pub fn judge(reports: &Reports, now_micros: i64) -> Judgement {
    let now = now_micros;
    let mut judged: BTreeMap<String, Judged> = BTreeMap::new();
    for (venue, status) in &reports.captures {
        let (service, j) = capture(venue, status.as_ref(), now);
        judged.insert(service, j);
    }
    for ledger_reports in &reports.ledgers {
        let (service, j) = ledger(
            ledger_reports,
            reports.snapshot_secs,
            reports.events_secs,
            now,
        );
        judged.insert(service, j);
    }
    judged.insert("record".into(), record(reports.record.as_ref(), now));
    if let Some(report) = &reports.paper {
        judged.insert("paper".into(), paper(report.as_ref(), now));
    }
    if let Some(records) = reports.algo_records {
        judged.insert("markets".into(), algo_records(records, now));
    }
    for exec_reports in &reports.execs {
        let (service, j) = exec(exec_reports, now);
        judged.insert(service, j);
        let (service, j) = exec_guard(exec_reports, now);
        judged.insert(service, j);
    }
    if let Some(sync) = &reports.state_sync {
        let markets = judged
            .entry("markets".into())
            .or_insert_with(|| Judged::at(None));
        state_sync(sync, markets);
    }
    for report in &reports.backups {
        let (service, j) = backup(report, now);
        judged.insert(service, j);
    }
    if let Some(lags) = &reports.backup_copy {
        judged.insert("backup:copy".into(), backup_copy(lags, now));
    }
    if let Some(report) = &reports.restore_test {
        judged.insert("backup:restore-test".into(), restore_test(report, now));
    }
    for document in &reports.starts {
        starts(document, now, &mut judged);
    }

    let services: Vec<ServiceHealth> = judged
        .into_iter()
        .map(|(service, j)| {
            let state = j
                .findings
                .iter()
                .map(|(s, _)| *s)
                .max()
                .unwrap_or(State::Well);
            let mut findings: Vec<Finding> = j.findings.into_iter().map(|(_, f)| f).collect();
            findings.sort_by(|a, b| a.id.cmp(&b.id));
            ServiceHealth {
                service,
                state,
                reported_at_micros: j.reported_at_micros,
                findings,
            }
        })
        .collect();
    Judgement {
        at_micros: now,
        state: services
            .iter()
            .map(|s| s.state)
            .max()
            .unwrap_or(State::Well),
        services,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const T: i64 = 1_795_800_000_000_000;
    const S: i64 = SECOND;

    fn capture_status(observed: i64) -> serde_json::Value {
        json!({
            "venue": "hyperliquid", "observed_at_micros": observed, "build": "b",
            "started_at_micros": observed - 3_600 * S, "config_hash": "c",
            "connection": "connected", "subs_held": 54, "subs_declared": 54, "subs_refused": 0,
            "pairs": [{"ticker": "BTC", "series": "quotes", "state": "live",
                       "last_recv_micros": observed - S, "count": 10}]
        })
    }

    fn ledger_status(at: i64) -> serde_json::Value {
        json!({
            "venue": "derive-xyz", "at_micros": at,
            "accounts": {
                "purse": {"polled": true, "answered_micros": {"": at}, "missed": 0,
                          "key_expires_micros": T + 90 * 86_400 * S},
                "purse_s1": {"master": "purse", "polled": true, "answered_micros": {"": at}, "missed": 0},
                "purse_s2": {"master": "purse", "polled": true, "answered_micros": {"": at}, "missed": 0}
            },
            "discovery": {}, "role_unverified": [], "dex_unverified": []
        })
    }

    fn well() -> Reports {
        Reports {
            captures: vec![("hyperliquid".into(), Some(capture_status(T - 2 * S)))],
            ledgers: vec![LedgerReports {
                venue: "derive-xyz".into(),
                status: Some(ledger_status(T - 100 * S)),
                fold: Some(
                    json!({"venue": "derive-xyz", "at_micros": T - 100 * S, "accounts": {}, "unread": []}),
                ),
            }],
            starts: vec![json!({"service": "ledger:derive-xyz",
                                "starts": [{"at_micros": T - 3_600 * S, "outcome": "started"}]})],
            record: Some(json!({"judged_at_micros": T - 600 * S, "checked": 12, "findings": []})),
            snapshot_secs: 300,
            events_secs: Some(300),
            paper: None,
            algo_records: None,
            execs: Vec::new(),
            state_sync: None,
            backups: Vec::new(),
            backup_copy: None,
            restore_test: None,
        }
    }

    /// The ledger's report at `T - 100 s`, `purse_s1`'s stream as given.
    fn streaming(connected: bool, down: Option<i64>, last_connected: Option<i64>) -> Reports {
        let mut reports = well();
        let status = reports.ledgers[0].status.as_mut().unwrap();
        let account = &mut status["accounts"]["purse_s1"];
        account["stream_connected"] = connected.into();
        if let Some(down) = down {
            account["stream_down_micros"] = down.into();
        }
        if let Some(at) = last_connected {
            account["stream_connected_micros"] = at.into();
        }
        reports
    }

    #[test]
    fn a_stream_down_for_two_minutes_is_a_finding_naming_the_account_and_its_last_connection() {
        let j = judge(&streaming(false, Some(T - 120 * S), Some(T - 3_600 * S)), T);
        let f = finding(&j, "ledger:derive-xyz/stream-down/purse_s1");
        assert!(f.observed.contains("`purse_s1`"), "{}", f.observed);
        assert!(f.observed.contains("last connected at"), "{}", f.observed);
        assert_eq!(f.since_micros, Some(T - 3_600 * S));
    }

    #[test]
    fn a_stream_that_reconnects_inside_the_minute_is_no_finding() {
        // Down twenty seconds, then connected again: the report says connected.
        let j = judge(&streaming(true, Some(T - 40 * S), Some(T - 20 * S)), T);
        assert!(
            !ids(&j).iter().any(|i| i.contains("stream-down")),
            "{:?}",
            ids(&j)
        );
        // And down for less than the minute is not one yet.
        let j = judge(&streaming(false, Some(T - 30 * S), Some(T - 3_600 * S)), T);
        assert!(
            !ids(&j).iter().any(|i| i.contains("stream-down")),
            "{:?}",
            ids(&j)
        );
    }

    #[test]
    fn a_stream_never_connected_says_so() {
        let j = judge(&streaming(false, Some(T - 90 * S), None), T);
        let f = finding(&j, "ledger:derive-xyz/stream-down/purse_s1");
        assert!(
            f.observed.contains("last connected never"),
            "{}",
            f.observed
        );
    }

    fn service<'a>(judgement: &'a Judgement, name: &str) -> &'a ServiceHealth {
        judgement
            .services
            .iter()
            .find(|s| s.service == name)
            .unwrap_or_else(|| panic!("no {name} in {judgement:?}"))
    }

    fn finding<'a>(judgement: &'a Judgement, id: &str) -> &'a Finding {
        judgement
            .services
            .iter()
            .flat_map(|s| &s.findings)
            .find(|f| f.id == id)
            .unwrap_or_else(|| panic!("no {id} in {judgement:#?}"))
    }

    fn ids(judgement: &Judgement) -> Vec<&str> {
        judgement
            .services
            .iter()
            .flat_map(|s| &s.findings)
            .map(|f| f.id.as_str())
            .collect()
    }

    #[test]
    fn every_service_reporting_on_time_holds_no_finding() {
        let judged = judge(&well(), T);
        assert_eq!(ids(&judged), Vec::<&str>::new(), "{judged:#?}");
        assert_eq!(judged.state, State::Well);
        let names: Vec<&str> = judged.services.iter().map(|s| s.service.as_str()).collect();
        assert_eq!(
            names,
            vec!["capture:hyperliquid", "ledger:derive-xyz", "record"]
        );
        assert_eq!(
            service(&judged, "ledger:derive-xyz").reported_at_micros,
            Some(T - 100 * S)
        );
    }

    #[test]
    fn a_ledger_that_stops_reporting_is_down_naming_when() {
        let mut reports = well();
        let at = T - 700 * S;
        reports.ledgers[0].status = Some(ledger_status(at));
        let judged = judge(&reports, T);
        let f = finding(&judged, "ledger:derive-xyz/not-reporting");
        assert!(
            f.observed.contains(&time_of(at)) && f.observed.contains("700 s"),
            "{f:?}"
        );
        assert_eq!(f.since_micros, Some(at));
        assert_eq!(service(&judged, "ledger:derive-xyz").state, State::Down);
        assert_eq!(judged.state, State::Down);
        // 699 s old is within 2 × 300 + 60.
        reports.ledgers[0].status = Some(ledger_status(T - 659 * S));
        assert!(!ids(&judge(&reports, T)).contains(&"ledger:derive-xyz/not-reporting"));
    }

    #[test]
    fn a_declared_service_that_never_reported_is_a_finding() {
        let mut reports = well();
        reports.ledgers[0].status = None;
        reports.captures[0].1 = None;
        reports.record = None;
        let judged = judge(&reports, T);
        for id in [
            "ledger:derive-xyz/never-reported",
            "capture:hyperliquid/never-reported",
            "record/never-reported",
        ] {
            assert!(ids(&judged).contains(&id), "{id}: {judged:#?}");
        }
    }

    #[test]
    fn what_capture_reports_wrong_is_a_finding() {
        let mut reports = well();
        let mut status = capture_status(T - 2 * S);
        status["subs_held"] = json!(50);
        reports.captures[0].1 = Some(status);
        let judged = judge(&reports, T);
        let f = finding(&judged, "capture:hyperliquid/subscriptions");
        assert!(
            f.observed.contains("50") && f.observed.contains("54"),
            "{f:?}"
        );
        assert_eq!(
            service(&judged, "capture:hyperliquid").state,
            State::Warning
        );

        // Silent for 90 s: not reporting.
        reports.captures[0].1 = Some(capture_status(T - 90 * S));
        assert!(ids(&judge(&reports, T)).contains(&"capture:hyperliquid/not-reporting"));

        // Down, and nothing received for two minutes before it said so.
        let mut status = capture_status(T - 2 * S);
        status["connection"] = json!("down");
        status["pairs"][0]["last_recv_micros"] = json!(T - 122 * S);
        reports.captures[0].1 = Some(status.clone());
        let judged = judge(&reports, T);
        assert_eq!(
            finding(&judged, "capture:hyperliquid/disconnected").since_micros,
            Some(T - 122 * S)
        );
        // Down a moment ago: not yet a minute.
        status["pairs"][0]["last_recv_micros"] = json!(T - 10 * S);
        reports.captures[0].1 = Some(status);
        assert!(!ids(&judge(&reports, T)).contains(&"capture:hyperliquid/disconnected"));
    }

    #[test]
    fn a_capture_just_started_is_still_subscribing() {
        // As measured on 2026-11-27: 4 of 27 held 14 s after a restart.
        let mut reports = well();
        let observed = T - 2 * S;
        let mut status = capture_status(observed);
        status["started_at_micros"] = json!(observed - 14 * S);
        status["subs_held"] = json!(4);
        status["subs_declared"] = json!(27);
        reports.captures[0].1 = Some(status.clone());
        let judged = judge(&reports, T);
        assert!(
            !ids(&judged).contains(&"capture:hyperliquid/subscriptions"),
            "{judged:#?}"
        );
        assert_eq!(service(&judged, "capture:hyperliquid").state, State::Well);
        // Still short three minutes after its start: a finding.
        status["started_at_micros"] = json!(observed - (SUBSCRIBE_GRACE_SECS + 1) * S);
        reports.captures[0].1 = Some(status);
        assert!(ids(&judge(&reports, T)).contains(&"capture:hyperliquid/subscriptions"));
    }

    /// A capture four hours old, short at 7 of 27, its connection `age`
    /// seconds old (`None`: no connection open).
    fn handed_over(age: Option<u64>) -> serde_json::Value {
        let observed = T - 2 * S;
        let mut status = capture_status(observed);
        status["started_at_micros"] = json!(observed - 4 * 3_600 * S);
        status["session_age_secs"] = json!(age);
        status["subs_held"] = json!(7);
        status["subs_declared"] = json!(27);
        if age.is_none() {
            status["connection"] = json!("down");
        }
        status
    }

    fn short(status: serde_json::Value) -> bool {
        let mut reports = well();
        reports.captures[0].1 = Some(status);
        ids(&judge(&reports, T)).contains(&"capture:hyperliquid/subscriptions")
    }

    #[test]
    fn a_handover_is_graced_as_a_start_is() {
        // The 2026-11-28 flood: 7 of 27 five seconds after a handover, on a
        // capture hours old, while all 27 delivered.
        assert!(!short(handed_over(Some(5))), "just handed over");
        assert!(
            !short(handed_over(Some(SUBSCRIBE_GRACE_SECS as u64))),
            "at the grace exactly"
        );
        // Still short four minutes into the connection: a finding.
        let mut reports = well();
        reports.captures[0].1 = Some(handed_over(Some(4 * 60)));
        let judged = judge(&reports, T);
        let f = finding(&judged, "capture:hyperliquid/subscriptions");
        assert_eq!(
            f.observed,
            "capture:hyperliquid holds 7 subscriptions of 27 declared"
        );
        // The spec's first scenario: 50 of 54, five minutes into a connection.
        let mut status = capture_status(T - 2 * S);
        status["session_age_secs"] = json!(5 * 60);
        status["subs_held"] = json!(50);
        assert!(short(status));
    }

    #[test]
    fn no_connection_is_the_disconnected_findings_and_not_a_shortfall() {
        let status = handed_over(None);
        assert!(
            status.as_object().unwrap().contains_key("session_age_secs"),
            "stated as null"
        );
        assert!(!short(status.clone()));
        // Whether it is disconnected is judged by that finding's own minute:
        // nothing received for two minutes before it said so.
        let mut reports = well();
        let mut status = status;
        status["pairs"][0]["last_recv_micros"] = json!(T - 2 * S - 120 * S);
        reports.captures[0].1 = Some(status);
        let judged = judge(&reports, T);
        assert!(
            ids(&judged).contains(&"capture:hyperliquid/disconnected"),
            "{judged:#?}"
        );
        assert!(!ids(&judged).contains(&"capture:hyperliquid/subscriptions"));
    }

    /// A capture four minutes into its connection, 39 declared: BTC and BABA,
    /// each with its pairs in the states given, and 33 more held elsewhere.
    fn quiet(babas: [(&str, &str); 3], btc_funding: &str) -> serde_json::Value {
        let observed = T - 2 * S;
        let mut status = capture_status(observed);
        status["session_age_secs"] = json!(4 * 60);
        let mut pairs = vec![
            json!({"ticker": "BTC", "series": "quotes", "state": "live", "last_recv_micros": observed - S}),
            json!({"ticker": "BTC", "series": "candles", "state": "live", "last_recv_micros": observed - S}),
            json!({"ticker": "BTC", "series": "funding", "state": btc_funding}),
        ];
        for (series, state) in babas {
            pairs.push(json!({"ticker": "BABA", "series": series, "state": state}));
        }
        let held = pairs
            .iter()
            .filter(|p| held_state(p["state"].as_str()))
            .count();
        status["pairs"] = json!(pairs);
        status["subs_held"] = json!(33 + held);
        status["subs_declared"] = json!(39);
        status
    }

    #[test]
    fn a_thin_markets_candles_wait_while_its_quotes_are_held() {
        let waiting = [
            ("quotes", "live"),
            ("candles", "notsubscribed"),
            ("funding", "live"),
        ];
        let status = quiet(waiting, "live");
        assert_eq!(status["subs_held"], json!(38));
        assert!(!short(status), "BABA between trades");
        // Its quotes too quiet for a minute: still held, still excused.
        assert!(!short(quiet(
            [
                ("quotes", "stale"),
                ("candles", "notsubscribed"),
                ("funding", "live")
            ],
            "live"
        )));
        // Capture's own spelling of the state, from `PairState::as_str`.
        assert!(!short(quiet(
            [
                ("quotes", "live"),
                ("candles", "not_subscribed"),
                ("funding", "live")
            ],
            "live"
        )));
    }

    #[test]
    fn a_quiet_pair_that_delivered_on_an_earlier_connection_waits() {
        // 2026-12-03: GBP's and 30Y's quotes unmoved for more than the grace
        // after a handover, every pair delivering within two connections.
        let observed = T - 2 * S;
        let quotes_last = |recv: Option<i64>| {
            let mut status = quiet(
                [
                    ("quotes", "notsubscribed"),
                    ("candles", "live"),
                    ("funding", "live"),
                ],
                "live",
            );
            if let Some(recv) = recv {
                status["pairs"][3]["last_recv_micros"] = json!(recv);
            }
            status
        };
        assert!(
            !short(quotes_last(Some(observed - 5 * 60 * S))),
            "delivered on the connection before"
        );
        assert!(
            !short(quotes_last(Some(observed - QUIET_DELIVERED_SECS * S))),
            "at the window exactly"
        );
        assert!(
            short(quotes_last(Some(observed - (QUIET_DELIVERED_SECS + 1) * S))),
            "silent for longer than two connections"
        );
        assert!(short(quotes_last(None)), "never delivered");
        // Quotes and candles both quiet: each excused by its own delivery.
        let mut both = quiet(
            [
                ("quotes", "notsubscribed"),
                ("candles", "notsubscribed"),
                ("funding", "live"),
            ],
            "live",
        );
        both["pairs"][3]["last_recv_micros"] = json!(observed - 5 * 60 * S);
        both["pairs"][4]["last_recv_micros"] = json!(observed - 6 * 60 * S);
        assert!(!short(both));
        // A capture that states no connection age: nothing is excused by
        // what an earlier connection delivered.
        let mut ageless = quotes_last(Some(observed - 5 * 60 * S));
        ageless.as_object_mut().unwrap().remove("session_age_secs");
        assert!(short(ageless));
    }

    #[test]
    fn candles_and_quotes_both_missing_or_another_series_missing_are_findings() {
        let mut reports = well();
        reports.captures[0].1 = Some(quiet(
            [
                ("quotes", "notsubscribed"),
                ("candles", "notsubscribed"),
                ("funding", "live"),
            ],
            "live",
        ));
        let judged = judge(&reports, T);
        assert_eq!(
            finding(&judged, "capture:hyperliquid/subscriptions").observed,
            "capture:hyperliquid holds 37 subscriptions of 39 declared"
        );
        let mut reports = well();
        reports.captures[0].1 = Some(quiet(
            [("quotes", "live"), ("candles", "live"), ("funding", "live")],
            "notsubscribed",
        ));
        let judged = judge(&reports, T);
        assert_eq!(
            finding(&judged, "capture:hyperliquid/subscriptions").observed,
            "capture:hyperliquid holds 38 subscriptions of 39 declared",
            "funding does not wait on a trade"
        );
        // Candles refused, not waiting: a refusal is never excused.
        assert!(short(quiet(
            [
                ("quotes", "live"),
                ("candles", "refused"),
                ("funding", "live")
            ],
            "live"
        )));
    }

    #[test]
    fn a_status_with_no_waiting_candles_is_counted_as_before() {
        // `capture_status` states one pair, BTC's quotes, and no candles: there
        // is nothing to excuse, and a shortfall is judged on the counts alone.
        let mut status = capture_status(T - 2 * S);
        status["subs_held"] = json!(53);
        assert!(short(status));
    }

    #[test]
    fn a_capture_that_states_no_connection_age_is_judged_by_its_start() {
        // `capture_status` predates the field: as before this change.
        let mut status = capture_status(T - 2 * S);
        assert!(!status.as_object().unwrap().contains_key("session_age_secs"));
        status["subs_held"] = json!(50);
        assert!(short(status.clone()), "an hour after its start");
        status["started_at_micros"] = json!(T - 2 * S - 14 * S);
        assert!(!short(status), "fourteen seconds after its start");
    }

    #[test]
    fn a_session_key_near_its_expiry_is_named_with_the_warning_and_the_expiry() {
        let mut reports = well();
        let expiry = T + 5 * 86_400 * S;
        let status = reports.ledgers[0].status.as_mut().unwrap();
        status["accounts"]["purse"]["key_expires_micros"] = json!(expiry);
        status["accounts"]["purse"]["key_warning"] = json!("the session key expires in 5 days");
        let judged = judge(&reports, T);
        let f = finding(&judged, "ledger:derive-xyz/key-expiry/purse");
        assert!(
            f.observed.contains("expires in 5 days") && f.observed.contains(&time_of(expiry)),
            "{f:?}"
        );
        assert_eq!(service(&judged, "ledger:derive-xyz").state, State::Warning);
    }

    #[test]
    fn a_ledger_refused_at_start_is_down_with_its_reason_and_only_that() {
        let mut reports = well();
        // Its status is old too: stopped is the fact, not-reporting follows.
        let mut status = ledger_status(T - 3_600 * S);
        status["stopped"] = json!(
            "`purse`: the session key holds `withdraw`, which the ledger does not read with. \
             Nothing is read with it until the key is fixed"
        );
        reports.ledgers[0].status = Some(status);
        let judged = judge(&reports, T);
        let f = finding(&judged, "ledger:derive-xyz/stopped");
        assert!(f.observed.contains("`withdraw`"), "{f:?}");
        assert_eq!(service(&judged, "ledger:derive-xyz").state, State::Down);
        let found = ids(&judged);
        assert!(
            !found.contains(&"ledger:derive-xyz/not-reporting"),
            "{found:?}"
        );
        assert!(
            !found.iter().any(|id| id.contains("no-answer")),
            "{found:?}"
        );
    }

    #[test]
    fn a_held_venue_is_one_fact_however_often_asked() {
        let mut reports = well();
        let until = T + 3 * S;
        reports.ledgers[0].status.as_mut().unwrap()["held_until_micros"] = json!(until);
        let first = judge(&reports, T);
        let second = judge(&reports, T + S);
        let f = finding(&first, "ledger:derive-xyz/held");
        assert!(f.observed.contains(&time_of(until)), "{f:?}");
        assert_eq!(f.id, finding(&second, "ledger:derive-xyz/held").id);
        // A hold that has passed is no finding.
        assert!(!ids(&judge(&reports, until + S)).contains(&"ledger:derive-xyz/held"));
    }

    #[test]
    fn an_account_without_an_answer_is_named_by_its_alias() {
        // The ledger reported at T - 100 s; purse_s2 had not answered for
        // 700 s by then.
        let mut reports = well();
        reports.ledgers[0].status.as_mut().unwrap()["accounts"]["purse_s2"]["answered_micros"] =
            json!({"": T - 800 * S});
        let judged = judge(&reports, T);
        let f = finding(&judged, "ledger:derive-xyz/no-answer/purse_s2");
        assert!(
            f.observed.contains("`purse_s2`") && f.observed.contains("700 s"),
            "{f:?}"
        );
        // 600 s before the report is within twice the cadence.
        reports.ledgers[0].status.as_mut().unwrap()["accounts"]["purse_s2"]["answered_micros"] =
            json!({"": T - 700 * S});
        assert!(
            !ids(&judge(&reports, T))
                .iter()
                .any(|id| id.contains("no-answer"))
        );
    }

    #[test]
    fn the_folds_unread_accounts_and_its_silence_are_findings() {
        let mut reports = well();
        reports.ledgers[0].fold =
            Some(json!({"venue": "derive-xyz", "at_micros": T - 800 * S, "unread": ["purse_s1"]}));
        let judged = judge(&reports, T);
        assert!(
            finding(&judged, "ledger:derive-xyz/fold-unread/purse_s1")
                .observed
                .contains("`purse_s1`")
        );
        let f = finding(&judged, "ledger:derive-xyz/fold-not-reporting");
        assert!(f.observed.contains("700 s"), "{f:?}");
    }

    #[test]
    fn a_stopped_ledger_is_one_finding_not_one_per_account() {
        // As measured on 2026-11-27: the last pass at 14:26:21, the clean
        // stop's status at 14:30:06.
        let pass = T - 865 * S;
        let stop = T - 640 * S;
        let mut reports = well();
        let mut status = ledger_status(pass);
        status["at_micros"] = json!(stop);
        reports.ledgers[0].status = Some(status);
        reports.ledgers[0].fold =
            Some(json!({"venue": "derive-xyz", "at_micros": pass, "accounts": {}, "unread": []}));
        let ledger = |at| {
            let judged = judge(&reports, at);
            ids(&judged)
                .into_iter()
                .filter(|id| id.starts_with("ledger:"))
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        // Its accounts are not yet silent as of its last report, whatever the
        // clock says now.
        assert_eq!(ledger(T), Vec::<String>::new());
        // Past the allowance from that report: one fact.
        assert_eq!(
            ledger(T + 30 * S),
            vec!["ledger:derive-xyz/not-reporting".to_string()]
        );
        assert_eq!(
            ledger(T + 3_600 * S),
            vec!["ledger:derive-xyz/not-reporting".to_string()]
        );
    }

    #[test]
    fn what_the_launcher_records_wrong_is_a_finding() {
        let mut reports = well();
        reports.starts = vec![json!({"service": "flows", "starts": [
            {"at_micros": T - 3_600 * S, "outcome": "started"},
            {"at_micros": T - 60 * S, "outcome": "refused", "reason": "no folder at var/tape"}
        ]})];
        let judged = judge(&reports, T);
        let f = finding(&judged, "flows/refused");
        assert!(f.observed.contains("no folder at var/tape"), "{f:?}");
        assert_eq!(service(&judged, "flows").state, State::Down);

        // A refusal followed by a start is over.
        reports.starts = vec![json!({"service": "flows", "starts": [
            {"at_micros": T - 120 * S, "outcome": "refused", "reason": "x"},
            {"at_micros": T - 60 * S, "outcome": "started"}
        ]})];
        assert!(!ids(&judge(&reports, T)).contains(&"flows/refused"));

        // Four starts in ten minutes: a loop.
        let starts: Vec<serde_json::Value> = (1..=4)
            .map(|n| json!({"at_micros": T - n * 10 * S, "outcome": "started"}))
            .collect();
        reports.starts = vec![json!({"service": "ledger:derive-xyz", "starts": starts})];
        let judged = judge(&reports, T);
        let f = finding(&judged, "ledger:derive-xyz/restarting");
        assert!(
            f.observed.contains("4 times") && f.observed.contains("started"),
            "{f:?}"
        );
        assert_eq!(service(&judged, "ledger:derive-xyz").state, State::Down);
    }

    #[test]
    fn the_record_judges_findings_are_the_deployments_by_where_and_bound() {
        let mut reports = well();
        let written = |count: u32| {
            json!({"judged_at_micros": T - 600 * S, "checked": 12, "findings": [{
                "observed": format!("{count} segments in a closed partition"),
                "expected": "at most 64",
                "at": "var/archive/venue=hyperliquid/kind=trades/date=2026-11-20"
            }]})
        };
        reports.record = Some(written(3_589));
        let first = judge(&reports, T);
        let f = &service(&first, "record").findings[0];
        assert!(
            f.observed.contains("3589 segments") && f.observed.contains("date=2026-11-20"),
            "{f:?}"
        );
        assert_eq!(f.expected, "at most 64");
        // The count moves; the fact, and its identity, do not.
        reports.record = Some(written(3_601));
        assert_eq!(service(&judge(&reports, T), "record").findings[0].id, f.id);
        // Three hours without a report: the judge has stopped judging.
        reports.record =
            Some(json!({"judged_at_micros": T - 3 * 3_600 * S, "checked": 1, "findings": []}));
        assert!(ids(&judge(&reports, T)).contains(&"record/not-reporting"));
    }

    #[test]
    fn a_finding_names_no_address_identifier_or_amount() {
        let mut reports = well();
        let status = reports.ledgers[0].status.as_mut().unwrap();
        // Fields a report may hold that the judge must never repeat.
        status["wallet"] = json!("0x0009000900090009000900090009000900090009");
        status["accounts"]["purse_s2"]["subaccount_id"] = json!(424_242_001);
        status["accounts"]["purse_s2"]["initial_margin"] = json!("932.2013060107");
        status["accounts"]["purse_s2"]["answered_micros"] = json!({"": T - 700 * S});
        status["held_until_micros"] = json!(T + S);
        reports.ledgers[0].fold = Some(json!({"at_micros": T - 700 * S, "unread": ["purse_s2"],
                                             "accounts": {"purse_s2": {"value": "932.2013060107"}}}));
        let judged = judge(&reports, T);
        let text = serde_json::to_string(&judged).unwrap();
        for private in ["0x0009", "424242001", "932.2013"] {
            assert!(!text.contains(private), "{private} in {text}");
        }
        assert!(text.contains("purse_s2"), "the alias is what names it");
    }

    #[test]
    fn the_state_is_the_worst_finding() {
        let mut reports = well();
        reports.ledgers[0].status.as_mut().unwrap()["held_until_micros"] = json!(T + S);
        let judged = judge(&reports, T);
        assert_eq!(judged.state, State::Warning);
        reports.captures[0].1 = Some(capture_status(T - 120 * S));
        let judged = judge(&reports, T);
        assert_eq!(judged.state, State::Down);
        assert_eq!(service(&judged, "ledger:derive-xyz").state, State::Warning);
        let as_json = serde_json::to_value(&judged).unwrap();
        assert_eq!(as_json["state"], "down");
    }

    fn exec_reports(exec: serde_json::Value, guard: serde_json::Value) -> Reports {
        Reports {
            execs: vec![ExecReports {
                venue: "hyperliquid".into(),
                exec: Some(exec),
                guard: Some(guard),
            }],
            ..Reports::default()
        }
    }

    fn findings_of(judgement: &Judgement, service: &str) -> Vec<String> {
        judgement
            .services
            .iter()
            .find(|s| s.service == service)
            .map(|s| s.findings.iter().map(|f| f.id.clone()).collect())
            .unwrap_or_default()
    }

    fn derive_reports(exec: serde_json::Value) -> Reports {
        Reports {
            execs: vec![ExecReports {
                venue: "derive-xyz".into(),
                exec: Some(exec),
                guard: None,
            }],
            ..Reports::default()
        }
    }

    fn derive_service(exec: serde_json::Value, now: i64) -> ServiceHealth {
        judge(&derive_reports(exec), now)
            .services
            .into_iter()
            .find(|s| s.service == "exec:derive-xyz")
            .expect("judged")
    }

    /// service-health, "MMP frozen on BTC".
    #[test]
    fn a_frozen_mmp_names_the_subaccount_and_currency_and_is_not_well() {
        let now = 1_796_000_000_000_000;
        let s = derive_service(
            json!({
                "venue": "derive-xyz", "heartbeat_ms": now / 1_000 - 1_000,
                "order_lifetime_secs": 120,
                "accounts": {"purse_s4": {"halted": false, "universe": "PRIME",
                                          "mmp": {"BTC": "frozen", "ETH": "set"}}}
            }),
            now,
        );
        let ids: Vec<&str> = s.findings.iter().map(|f| f.id.as_str()).collect();
        assert_eq!(ids, ["exec:derive-xyz/mmp-frozen/purse_s4/BTC"]);
        assert!(
            s.findings[0].observed.contains("purse_s4") && s.findings[0].observed.contains("BTC")
        );
        assert_ne!(s.state, State::Well);
    }

    /// service-health, "The key nears expiry".
    #[test]
    fn a_key_near_its_expiry_says_the_days_left_and_names_no_key() {
        let now = 1_796_000_000_000_000;
        let s = derive_service(
            json!({
                "venue": "derive-xyz", "heartbeat_ms": now / 1_000,
                "key_expiry_ms": now / 1_000 + 10 * 86_400_000, "key_days_left": 10,
                "key_warn": true, "accounts": {}
            }),
            now,
        );
        assert_eq!(s.findings.len(), 1);
        let f = &s.findings[0];
        assert_eq!(f.id, "exec:derive-xyz/key-expiring");
        assert!(f.observed.contains("10 days"), "{}", f.observed);
        assert!(!f.observed.contains("0x"), "{}", f.observed);
    }

    #[test]
    fn a_lapse_a_refused_key_an_unset_mmp_and_a_refused_start_are_each_said() {
        let now = 1_796_000_000_000_000;
        let s = derive_service(
            json!({
                "venue": "derive-xyz", "heartbeat_ms": now / 1_000,
                "key_refused": "galata-exec's session key holds `transfer`",
                "accounts": {"purse_s5": {"universe": "RWA", "mmp": {"NVDA": "unset"},
                    "last_lapse": {"label": "0xab", "instrument": "NVDA-PERP",
                                   "at_ms": now / 1_000 - 60_000,
                                   "why": "code 11000: Insufficient funds"}}}
            }),
            now,
        );
        let ids: Vec<&str> = s.findings.iter().map(|f| f.id.as_str()).collect();
        for id in [
            "exec:derive-xyz/key-refused",
            "exec:derive-xyz/mmp-unset/purse_s5/NVDA",
            "exec:derive-xyz/lapsed/purse_s5",
        ] {
            assert!(ids.contains(&id), "{id} in {ids:?}");
        }
        let lapse = s
            .findings
            .iter()
            .find(|f| f.id.ends_with("lapsed/purse_s5"))
            .unwrap();
        assert!(lapse.observed.contains("11000") && lapse.observed.contains("NVDA-PERP"));

        // A subaccount in another universe stops the start: health says why.
        let s = derive_service(
            json!({
                "venue": "derive-xyz", "heartbeat_ms": now / 1_000 - 600_000,
                "start_refused": "`purse_s5` is declared `PRIME`, and the venue places it in `RWA`",
                "accounts": {}
            }),
            now,
        );
        assert_eq!(s.state, State::Down);
        assert_eq!(s.findings[0].id, "exec:derive-xyz/start-refused");
        assert!(
            s.findings[0].observed.contains("`purse_s5`")
                && s.findings[0].observed.contains("`RWA`")
        );
    }

    fn derive_guard_service(guard: serde_json::Value, now: i64) -> ServiceHealth {
        let reports = Reports {
            execs: vec![ExecReports {
                venue: "derive-xyz".into(),
                exec: None,
                guard: Some(guard),
            }],
            ..Reports::default()
        };
        judge(&reports, now)
            .services
            .into_iter()
            .find(|s| s.service == "exec-guard:derive-xyz")
            .expect("judged")
    }

    /// service-health, "A refused cancel-all".
    #[test]
    fn a_refused_cancel_all_names_the_subaccount_and_the_venues_reason() {
        let now = 1_796_000_000_000_000;
        let s = derive_guard_service(
            json!({
                "venue": "derive-xyz", "checked_ms": now / 1_000, "stale": true,
                "refused": {"purse_s5": [now / 1_000, "code 14014: Rate limit exceeded"]},
                "key_refused": null, "key_unchecked": "private/session_keys: timed out"
            }),
            now,
        );
        let ids: Vec<&str> = s.findings.iter().map(|f| f.id.as_str()).collect();
        assert!(
            ids.contains(&"exec-guard:derive-xyz/cancel-all-refused/purse_s5"),
            "{ids:?}"
        );
        assert!(
            ids.contains(&"exec-guard:derive-xyz/key-unchecked"),
            "{ids:?}"
        );
        let f = s
            .findings
            .iter()
            .find(|f| f.id.ends_with("purse_s5"))
            .unwrap();
        assert!(f.observed.contains("purse_s5") && f.observed.contains("14014"));
        assert_ne!(s.state, State::Well);

        let s = derive_guard_service(
            json!({"venue": "derive-xyz", "checked_ms": now / 1_000,
                   "start_refused": "the guard's key: galata-exec's session key holds `withdraw`"}),
            now,
        );
        assert_eq!(s.state, State::Down);
        assert_eq!(s.findings[0].id, "exec-guard:derive-xyz/start-refused");
    }

    #[test]
    fn galata_exec_halted_mismatched_and_a_hand_fill_are_each_said() {
        let now_ms = T / 1_000;
        let reports = exec_reports(
            json!({
                "heartbeat_ms": now_ms - 3_000,
                "wallet_warn": true, "wallet_valid_until_ms": now_ms + 86_400_000 * 9,
                "accounts": {"acct_s1": {
                    "halted": true, "halted_by": "operator", "halted_at_micros": T - 60 * S,
                    "deadline_until_ms": now_ms - 30_000,
                    "window_rebuilt": true, "mismatched": ["BTC"],
                    "no_algo_fills": {"ETH": now_ms - 60_000, "SOL": now_ms - 3 * 86_400_000},
                }},
            }),
            json!({"checked_ms": now_ms - 2_000, "last_cancelled": null}),
        );
        let j = judge(&reports, T);
        let exec = findings_of(&j, "exec:hyperliquid");
        for id in [
            "exec:hyperliquid/halted/acct_s1",
            "exec:hyperliquid/wallet-expiring",
            "exec:hyperliquid/deadline-lapsed/acct_s1",
            "exec:hyperliquid/mismatched/acct_s1/BTC",
            "exec:hyperliquid/no-algo-fill/acct_s1/ETH",
        ] {
            assert!(exec.contains(&id.to_string()), "{id} in {exec:?}");
        }
        assert!(
            !exec.iter().any(|f| f.contains("SOL")),
            "three days old: no longer said"
        );
        let halted = j
            .services
            .iter()
            .find(|s| s.service == "exec:hyperliquid")
            .unwrap();
        let text = serde_json::to_string(halted).unwrap();
        assert!(text.contains("by operator"), "{text}");
        assert!(findings_of(&j, "exec-guard:hyperliquid").is_empty());
    }

    #[test]
    fn a_position_adopted_as_the_hands_is_stated_and_lowers_no_state() {
        let now_ms = T / 1_000;
        let exec = |account: serde_json::Value| {
            let reports = exec_reports(
                json!({"heartbeat_ms": now_ms - 3_000, "accounts": {"acct_s1": account}}),
                json!({"checked_ms": now_ms - 2_000, "last_cancelled": null}),
            );
            let j = judge(&reports, T);
            let s = j
                .services
                .iter()
                .find(|s| s.service == "exec:hyperliquid")
                .unwrap()
                .clone();
            (s.state, s.findings)
        };
        // An adoption and nothing else: stated, and well.
        let (state, findings) = exec(json!({
            "window_rebuilt": true, "mismatched": [], "hand": ["SOL"],
            "adoptions": [{"coin": "SOL", "at_ms": now_ms - 600_000}],
        }));
        assert_eq!(state, State::Well);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].id, "exec:hyperliquid/adopted/acct_s1/SOL");
        assert_eq!(findings[0].kind, "adopted");
        assert!(findings[0].observed.contains("no order was sent"));
        assert_eq!(findings[0].since_micros, Some((now_ms - 600_000) * 1_000));
        // Beside a real finding: that finding's state.
        let (state, findings) = exec(json!({
            "window_rebuilt": true, "mismatched": ["BTC"], "hand": ["SOL"],
        }));
        assert_eq!(state, State::Warning);
        assert_eq!(findings.len(), 2);
        // The hand's position closed: no longer stated, whatever was adopted.
        let (state, findings) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "adoptions": [{"coin": "SOL", "at_ms": now_ms - 600_000}],
        }));
        assert_eq!((state, findings.len()), (State::Well, 0));
    }

    #[test]
    fn a_resync_of_an_algos_coin_is_stated_newest_only_and_lowers_no_state() {
        let now_ms = T / 1_000;
        let exec = |account: serde_json::Value| {
            let reports = exec_reports(
                json!({"heartbeat_ms": now_ms - 3_000, "accounts": {"acct_s1": account}}),
                json!({"checked_ms": now_ms - 2_000, "last_cancelled": null}),
            );
            let j = judge(&reports, T);
            let s = j
                .services
                .iter()
                .find(|s| s.service == "exec:hyperliquid")
                .unwrap()
                .clone();
            (s.state, s.findings, serde_json::to_string(&j).unwrap())
        };
        let (t1, t2, t3) = (now_ms - 600_000, now_ms - 599_000, now_ms - 60_000);
        // One resync and nothing else: stated, and well.
        let (state, findings, _) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "resyncs": [{"algo": "a1", "coin": "BTC", "at_ms": t1, "by": "fill"}],
        }));
        assert_eq!(state, State::Well);
        assert_eq!(findings.len(), 1);
        assert_eq!(
            findings[0].id,
            format!("exec:hyperliquid/resynced/acct_s1/BTC/{t1}")
        );
        assert_eq!(findings[0].kind, "resynced");
        for words in [
            "on acct_s1",
            "a1's BTC",
            "after a hand fill",
            "no order was sent",
        ] {
            assert!(
                findings[0].observed.contains(words),
                "{words}: {}",
                findings[0].observed
            );
        }
        assert_eq!(findings[0].since_micros, Some(t1 * 1_000));
        // Two fills of one hand order: one statement, the later's.
        let (_, findings, _) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "resyncs": [
                {"algo": "a1", "coin": "BTC", "at_ms": t1, "by": "fill"},
                {"algo": "a1", "coin": "BTC", "at_ms": t2, "by": "fill"},
            ],
        }));
        assert_eq!(findings.len(), 1);
        assert!(findings[0].id.ends_with(&format!("/BTC/{t2}")));
        // A later hand trade: its identity, and the earlier one's no more.
        // Another coin, resynced by an adoption, is a statement of its own.
        let (state, findings, _) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "resyncs": [
                {"algo": "a1", "coin": "BTC", "at_ms": t1, "by": "fill"},
                {"algo": "a1", "coin": "BTC", "at_ms": t2, "by": "fill"},
                {"algo": "a1", "coin": "ETH", "at_ms": t2, "by": "adoption"},
                {"algo": "a1", "coin": "BTC", "at_ms": t3, "by": "fill"},
            ],
        }));
        assert_eq!(state, State::Well);
        let ids: Vec<&str> = findings.iter().map(|f| f.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                format!("exec:hyperliquid/resynced/acct_s1/BTC/{t3}"),
                format!("exec:hyperliquid/resynced/acct_s1/ETH/{t2}"),
            ]
        );
        assert!(
            findings[1]
                .observed
                .contains("after a difference was adopted")
        );
        // Beside a real finding: that finding's state.
        let (state, findings, _) = exec(json!({
            "window_rebuilt": true, "mismatched": ["SOL"],
            "resyncs": [{"algo": "a1", "coin": "BTC", "at_ms": t1, "by": "fill"}],
        }));
        assert_eq!((state, findings.len()), (State::Warning, 2));
    }

    #[test]
    fn a_resync_is_stated_for_a_day_at_most_and_holds_no_figure() {
        let now_ms = T / 1_000;
        let exec = |account: serde_json::Value| {
            let reports = exec_reports(
                json!({"heartbeat_ms": now_ms - 3_000, "accounts": {"acct_s1": account}}),
                json!({"checked_ms": now_ms - 2_000, "last_cancelled": null}),
            );
            let j = judge(&reports, T);
            let s = j
                .services
                .iter()
                .find(|s| s.service == "exec:hyperliquid")
                .unwrap()
                .clone();
            (s.state, s.findings, serde_json::to_string(&j).unwrap())
        };
        let day_ms = EXEC_RESYNC_STATED_SECS * 1_000;
        // Just inside the day: stated. Just past it: not, though still listed.
        let (_, findings, _) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "resyncs": [{"algo": "a1", "coin": "BTC", "at_ms": now_ms - day_ms + 1_000, "by": "fill"}],
        }));
        assert_eq!(findings.len(), 1);
        let (state, findings, _) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "resyncs": [{"algo": "a1", "coin": "BTC", "at_ms": now_ms - day_ms - 1_000, "by": "fill"}],
        }));
        assert_eq!((state, findings.len()), (State::Well, 0));
        // galata-exec restarted, or was built before resyncs: none stated.
        for account in [
            json!({"window_rebuilt": true, "mismatched": [], "resyncs": []}),
            json!({"window_rebuilt": true, "mismatched": []}),
        ] {
            let (state, findings, _) = exec(account);
            assert_eq!((state, findings.len()), (State::Well, 0));
        }
        // No size and no price: a figure a report might carry beside the
        // resync is not copied into the judgement.
        let (_, findings, judgement) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "resyncs": [{"algo": "a1", "coin": "BTC", "at_ms": now_ms - 60_000, "by": "fill",
                         "size": "3.14159", "price": "27182.8"}],
        }));
        assert_eq!(findings.len(), 1);
        assert!(
            !judgement.contains("3.14159") && !judgement.contains("27182"),
            "{judgement}"
        );
    }

    #[test]
    fn a_fill_whose_owner_is_not_yet_known_is_a_warning_once_it_has_stood_a_minute() {
        let now_ms = T / 1_000;
        let exec = |account: serde_json::Value| {
            let reports = exec_reports(
                json!({"heartbeat_ms": now_ms - 3_000, "accounts": {"acct_s1": account}}),
                json!({"checked_ms": now_ms - 2_000, "last_cancelled": null}),
            );
            let j = judge(&reports, T);
            let s = j
                .services
                .iter()
                .find(|s| s.service == "exec:hyperliquid")
                .unwrap()
                .clone();
            (s.state, s.findings)
        };
        // Settled within the minute: never said.
        let (state, findings) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "undetermined": {"ETH": now_ms - 59_000},
        }));
        assert_eq!((state, findings.len()), (State::Well, 0));
        // The venue stays silent: a warning of its own, since the fill.
        let (state, findings) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "undetermined": {"ETH": now_ms - 120_000},
        }));
        assert_eq!(state, State::Warning);
        assert_eq!(findings.len(), 1);
        assert_eq!(
            findings[0].id,
            "exec:hyperliquid/undetermined-fill/acct_s1/ETH"
        );
        assert_eq!(findings[0].kind, "undetermined-fill");
        assert!(findings[0].observed.contains("still being asked"));
        assert_eq!(findings[0].since_micros, Some((now_ms - 120_000) * 1_000));
        // Apart from a fill known to be no algo's, which keeps its own.
        let (_, findings) = exec(json!({
            "window_rebuilt": true, "mismatched": [],
            "undetermined": {"ETH": now_ms - 120_000},
            "no_algo_fills": {"SOL": now_ms - 60_000},
        }));
        let ids: Vec<&str> = findings.iter().map(|f| f.id.as_str()).collect();
        assert!(
            ids.contains(&"exec:hyperliquid/undetermined-fill/acct_s1/ETH"),
            "{ids:?}"
        );
        assert!(
            ids.contains(&"exec:hyperliquid/no-algo-fill/acct_s1/SOL"),
            "{ids:?}"
        );
        // A report from a galata-exec built before the field: as before.
        let (state, findings) = exec(json!({"window_rebuilt": true, "mismatched": []}));
        assert_eq!((state, findings.len()), (State::Well, 0));
    }

    #[test]
    fn a_guard_that_cancelled_keeps_its_cancellation_while_it_is_silent() {
        // GAL-46: a gap in the guard's reports used to drop its standing
        // cancellation, which then came back as a new finding, and the
        // watcher alerted one old cancellation again after every gap.
        let now_ms = T / 1_000;
        let exec = json!({"heartbeat_ms": now_ms - 1_000, "accounts": {}});
        let cancelled = json!([now_ms - 3_600_000, 3]);
        let reporting = exec_reports(
            exec.clone(),
            json!({"checked_ms": now_ms - 1_000, "last_cancelled": cancelled}),
        );
        let silent = exec_reports(
            exec,
            json!({"checked_ms": now_ms - 120_000, "last_cancelled": cancelled}),
        );
        assert_eq!(
            findings_of(&judge(&reporting, T), "exec-guard:hyperliquid"),
            vec!["exec-guard:hyperliquid/cancelled"]
        );
        let mut while_silent = findings_of(&judge(&silent, T), "exec-guard:hyperliquid");
        while_silent.sort();
        assert_eq!(
            while_silent,
            vec![
                "exec-guard:hyperliquid/cancelled",
                "exec-guard:hyperliquid/not-reporting"
            ],
            "the cancellation stands through the gap, under the same identity"
        );
        // A guard that has written nothing is only not reporting.
        let mut none = exec_reports(json!(null), json!(null));
        none.execs[0].guard = None;
        assert_eq!(
            findings_of(&judge(&none, T), "exec-guard:hyperliquid"),
            vec!["exec-guard:hyperliquid/not-reporting"]
        );
    }

    #[test]
    fn a_silent_galata_exec_and_a_guard_that_cancelled_are_said() {
        let now_ms = T / 1_000;
        let reports = exec_reports(
            json!({"heartbeat_ms": now_ms - 120_000, "accounts": {}}),
            json!({"checked_ms": now_ms - 1_000, "last_cancelled": [now_ms - 90_000, 3]}),
        );
        let j = judge(&reports, T);
        assert_eq!(
            findings_of(&j, "exec:hyperliquid"),
            vec!["exec:hyperliquid/not-reporting"]
        );
        assert_eq!(
            findings_of(&j, "exec-guard:hyperliquid"),
            vec!["exec-guard:hyperliquid/cancelled"]
        );
        let none = exec_reports(json!(null), json!(null));
        let j = judge(
            &Reports {
                execs: vec![ExecReports {
                    venue: "hyperliquid".into(),
                    exec: None,
                    guard: None,
                }],
                ..none
            },
            T,
        );
        assert_eq!(
            findings_of(&j, "exec-guard:hyperliquid"),
            vec!["exec-guard:hyperliquid/not-reporting"]
        );
    }

    #[test]
    fn a_rebuild_and_a_difference_of_the_state_folder_are_said() {
        let reports = Reports {
            state_sync: Some(json!({
                "seeded": {}, "rebuilt": {"ALGOS": 2, "STRATEGIES": 40},
                "differing": ["STRATEGIES/hyperliquid.acct.7"], "failed": null,
            })),
            ..Reports::default()
        };
        let j = judge(&reports, T);
        let markets = j.services.iter().find(|s| s.service == "markets").unwrap();
        let ids: Vec<&str> = markets.findings.iter().map(|f| f.id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "markets/state-differs/STRATEGIES/hyperliquid.acct.7",
                "markets/state-rebuilt"
            ]
        );
        assert!(
            markets.findings[1].observed.contains("token"),
            "{:?}",
            markets.findings[1]
        );
        let quiet = Reports {
            state_sync: Some(
                json!({"seeded": {"ALGOS": 1}, "rebuilt": {}, "differing": [], "failed": null}),
            ),
            ..Reports::default()
        };
        let j = judge(&quiet, T);
        assert!(
            j.services
                .iter()
                .find(|s| s.service == "markets")
                .is_none_or(|m| m.findings.is_empty()),
            "a seed says nothing"
        );
    }

    #[test]
    fn galata_markets_is_said_when_it_does_not_follow_the_algo_records() {
        let mut reports = Reports {
            algo_records: Some(AlgoRecords {
                following: true,
                since_micros: T - 3_600 * S,
            }),
            ..Reports::default()
        };
        let markets = |j: &Judgement| j.services.iter().find(|s| s.service == "markets").cloned();
        assert_eq!(markets(&judge(&reports, T)).unwrap().state, State::Well);
        reports.algo_records = Some(AlgoRecords {
            following: false,
            since_micros: T - 10 * S,
        });
        assert_eq!(
            markets(&judge(&reports, T)).unwrap().state,
            State::Well,
            "a start reading them is given its allowance"
        );
        reports.algo_records = Some(AlgoRecords {
            following: false,
            since_micros: T - 120 * S,
        });
        let judged = markets(&judge(&reports, T)).unwrap();
        assert_eq!(judged.state, State::Warning);
        assert_eq!(judged.findings[0].id, "markets/algo-records");
        reports.algo_records = None;
        assert!(
            markets(&judge(&reports, T)).is_none(),
            "off the bus, nothing to say"
        );
    }

    #[test]
    fn galata_paper_is_judged_by_its_report_beside_its_start_record() {
        let healthy = json!({"at_micros": T - 5 * S, "caught_up": true,
            "market_micros": T - 2 * S, "unpublished": 0});
        let mut reports = Reports {
            paper: Some(Some(healthy)),
            ..Reports::default()
        };
        let well = judge(&reports, T);
        let paper = well.services.iter().find(|s| s.service == "paper").unwrap();
        assert_eq!(paper.state, State::Well, "{:?}", paper.findings);

        reports.paper = Some(Some(json!({"at_micros": T - 5 * S, "caught_up": false,
            "market_micros": T - 300 * S, "unpublished": 4,
            "unpublished_since_micros": T - 90 * S})));
        let judged = judge(&reports, T);
        for id in [
            "paper/catching-up",
            "paper/market-behind",
            "paper/unpublished",
        ] {
            assert_eq!(finding(&judged, id).id, id);
        }

        reports.paper = Some(Some(json!({"at_micros": T - 120 * S})));
        assert_eq!(
            finding(&judge(&reports, T), "paper/not-reporting").kind,
            "not-reporting"
        );
        reports.paper = Some(None);
        assert_eq!(
            finding(&judge(&reports, T), "paper/never-reported").kind,
            "never-reported"
        );
        reports.paper = None;
        assert!(
            !judge(&reports, T)
                .services
                .iter()
                .any(|s| s.service == "paper"),
            "not deployed"
        );
    }

    fn ids_of(judged: &Judgement, service: &str) -> Vec<String> {
        judged
            .services
            .iter()
            .filter(|s| s.service == service)
            .flat_map(|s| s.findings.iter().map(|f| f.id.clone()))
            .collect()
    }

    #[test]
    fn a_backup_host_unreachable_for_three_hours_is_a_finding_naming_the_failure() {
        let mut reports = well();
        reports.backups = vec![json!({
            "repo": "records", "repository": "galata-records",
            "last_success_micros": T - 3 * 3_600 * S, "snapshot": "s",
            "last_failure": [T - 300 * S, "restic exited 1: the backup host did not answer"],
            "written_micros": T - 300 * S
        })];
        let judged = judge(&reports, T);
        assert_eq!(
            ids_of(&judged, "backup:records"),
            vec!["backup:records/stale"]
        );
        let finding = &judged
            .services
            .iter()
            .find(|s| s.service == "backup:records")
            .unwrap()
            .findings[0];
        assert!(
            finding.observed.contains("galata-records") && finding.observed.contains("10800s ago"),
            "{}",
            finding.observed
        );
        assert!(
            finding.observed.contains("did not answer"),
            "{}",
            finding.observed
        );
        assert_eq!(finding.since_micros, Some(T - 3 * 3_600 * S));

        // Two hours: within twice the cadence plus an hour.
        reports.backups[0]["last_success_micros"] = json!(T - 2 * 3_600 * S);
        assert!(ids_of(&judge(&reports, T), "backup:records").is_empty());
    }

    #[test]
    fn a_backup_never_succeeded_is_a_finding() {
        let mut reports = well();
        reports.backups = vec![json!({"repo": "market", "repository": "galata-market",
            "last_failure": [T - S, "nothing to back up"], "written_micros": T - S})];
        assert_eq!(
            ids_of(&judge(&reports, T), "backup:market"),
            vec!["backup:market/stale"]
        );
    }

    #[test]
    fn the_live_copy_behind_for_fifteen_minutes_is_a_finding_naming_how_long() {
        let mut reports = well();
        reports.backup_copy = Some(vec![
            CopyLag {
                stream: "KV_STRATEGIES".into(),
                unacknowledged: 1,
                behind_since_micros: Some(T - 900 * S),
            },
            CopyLag {
                stream: "KV_ALGOS".into(),
                unacknowledged: 2,
                behind_since_micros: Some(T - 60 * S),
            },
            CopyLag {
                stream: "KV_WATCHLIST".into(),
                unacknowledged: 0,
                behind_since_micros: None,
            },
        ]);
        let judged = judge(&reports, T);
        assert_eq!(
            ids_of(&judged, "backup:copy"),
            vec!["backup:copy/behind/KV_STRATEGIES"]
        );
        let finding = &judged
            .services
            .iter()
            .find(|s| s.service == "backup:copy")
            .unwrap()
            .findings[0];
        assert!(finding.observed.contains("900s"), "{}", finding.observed);
    }

    #[test]
    fn a_failed_restore_test_names_its_step_and_an_old_one_is_said() {
        let mut reports = well();
        reports.restore_test = Some(json!({"ran_micros": T - 3_600 * S, "ok": false,
            "failed_step": "rebuild the buckets", "why": "KV_ALGOS: 3 keys, expected 4"}));
        let judged = judge(&reports, T);
        assert_eq!(
            ids_of(&judged, "backup:restore-test"),
            vec!["backup:restore-test/failed"]
        );
        let finding = &judged
            .services
            .iter()
            .find(|s| s.service == "backup:restore-test")
            .unwrap()
            .findings[0];
        assert!(
            finding.observed.contains("rebuild the buckets"),
            "{}",
            finding.observed
        );

        reports.restore_test = Some(json!({"ran_micros": T - 9 * 86_400 * S, "ok": true}));
        assert_eq!(
            ids_of(&judge(&reports, T), "backup:restore-test"),
            vec!["backup:restore-test/stale"]
        );
        reports.restore_test = Some(json!({"ran_micros": T - 86_400 * S, "ok": true}));
        assert!(ids_of(&judge(&reports, T), "backup:restore-test").is_empty());
    }
}
