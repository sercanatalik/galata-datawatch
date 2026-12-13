//! What the process says about itself.
//!
//! **Two rules, and they are the whole of it.**
//!
//! *The local file is written first.* It is the surface that works when the
//! sink does not, and a surface that exists only on a bus cannot report that
//! the bus is unreachable.
//!
//! *It reports and never judges.* Every field is an elapsed time, a count or a
//! state; none says whether any of them is bad. A threshold inside the capture
//! process cannot be changed without a deploy, and is wrong for the next
//! instrument anyway. The component that judges is a different one, and it can
//! be changed without stopping capture.

use std::path::{Path, PathBuf};

use galata_wire::{Series, Ticker, Venue};

/// Whether the process is connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Connection {
    /// Nothing is open.
    Down,
    /// One connection, delivering.
    Connected,
    /// A handover is under way: two connections, one of them still delivering.
    Rotating,
}

/// What is true of one pair.
///
/// **States, not verdicts.** `Stale` says nothing has arrived for a minute;
/// it does not say that is wrong. A quiet instrument at four in the morning is
/// stale and healthy.
///
/// **A trailing minute, not the counting window.** The count tumbles — it
/// resets — and deciding staleness from it made every pair that had not spoken
/// since the reset read as stale because of the reset. Measured: five of
/// twenty-four pairs, for eight seconds, once a minute, all of them healthy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum PairState {
    /// Held, and something arrived within the last minute.
    Live,
    /// Held, and nothing has arrived for a minute.
    Stale,
    /// Held, and the venue's calendar says it should not be trading.
    Closed,
    /// The venue refused the subscription.
    Refused,
    /// Not subscribed, or not yet confirmed.
    NotSubscribed,
}

impl PairState {
    /// The discriminator.
    pub fn as_str(&self) -> &'static str {
        match self {
            PairState::Live => "live",
            PairState::Stale => "stale",
            PairState::Closed => "closed",
            PairState::Refused => "refused",
            PairState::NotSubscribed => "not_subscribed",
        }
    }
}

/// One pair's facts.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PairStatus {
    /// Which instrument.
    pub ticker: Ticker,
    /// Which series.
    pub series: Series,
    /// What is true of it.
    pub state: PairState,
    /// **Our** clock: when we last heard anything.
    pub last_recv_micros: Option<i64>,
    /// **The venue's** clock: the last event time it stated.
    ///
    /// Both are carried because the difference between them is the number that
    /// matters, and a surface reporting one of them cannot produce it.
    pub last_event_micros: Option<i64>,
    /// Messages in the counting window.
    ///
    /// **Not a rate.** The window's age is `count_window_secs` on the
    /// snapshot, and it is the denominator — this was called `count_1m` and
    /// held between 55% and 63% of a minute, differing per pair.
    pub count: u32,
    /// What the venue said, where it refused.
    pub reason: Option<String>,
}

/// An instrument that left the set while this process ran.
///
/// A fact, like every other field here: which, why and when. Whether the
/// operator should replace it is theirs to decide.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct LeftStatus {
    /// Which instrument.
    pub ticker: Ticker,
    /// In plain words: `expired`, or `no longer listed`.
    pub reason: String,
    /// When the loop stopped expecting it, on **our** clock.
    pub at_micros: i64,
}

/// A walk in progress.
///
/// **Present only while one is running.** An absent field is the honest answer
/// to "is it walking" — a `WalkStatus` left behind from the last one would say
/// a backfill is under way an hour after it finished, and nothing reading this
/// could tell.
///
/// Facts like every other field here: a range, a point and a count. Nothing
/// says whether the progress is acceptable, because a long backfill and a stuck
/// one look identical from inside the process and the component that decides
/// which is a different one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct WalkStatus {
    /// Which series is being walked.
    pub series: Series,
    /// The bar width, in microseconds.
    pub interval_micros: i64,
    /// Where the plan began, after the venue's reach clipped it.
    pub from_micros: i64,
    /// Where it was asked to reach.
    pub to_micros: i64,
    /// The point covered so far.
    pub reached_micros: i64,
    /// Requests made so far.
    pub requests_made: u32,
}

/// What capture spent of the venue's request budget
/// (`capture-request-weight`): weight as the venue states a request's, the
/// rows returned included; requests, for a venue that counts requests.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct RequestStatus {
    /// Spent in the last full minute of the clock. **0 where nothing was
    /// asked**, never left out.
    pub weight_last_minute: u64,
    /// Spent since this process started.
    pub weight_since_start: u64,
    /// The same, by what each request was for. They sum to the total.
    pub by_purpose: crate::capture::spend::ByPurpose,
    /// What capture's declared share of the venue's budget allows a minute.
    /// Absent where no walk share was given, so nothing is fetched.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowance_per_minute: Option<u64>,
    /// Requests the venue refused for pace since start.
    pub refusals: u64,
    /// When the last of them was. Absent while there has been none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_refusal_micros: Option<i64>,
}

/// What the declared history asked for one instrument at one bar width the
/// stream does not push (`capture-history-walk`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct WalkedWidth {
    /// Which instrument.
    pub ticker: Ticker,
    /// The bar width.
    pub interval_micros: i64,
    /// Whether the ask resumed from a bar the record holds. `false` is the
    /// width's whole reach.
    pub resumed: bool,
    /// Where the ask started.
    pub from_micros: i64,
    /// Bars returned so far. A bar the record already held counts.
    pub bars: u64,
    /// Where a span the venue no longer serves begins: after the newest bar
    /// held. Absent unless the outage outran the venue's reach.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unrecoverable_from_micros: Option<i64>,
    /// Where that span ends: the oldest bar the venue serves.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unrecoverable_to_micros: Option<i64>,
}

/// Everything the process knows about itself, at one moment.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Status {
    /// Which venue this process captures.
    pub venue: Venue,
    /// When this snapshot was taken.
    pub observed_at_micros: i64,
    /// What is running.
    pub build: String,
    /// When it started.
    pub started_at_micros: i64,
    /// What it was told, as an identifier — so a consumer can notice that two
    /// processes disagree about their configuration, which is otherwise
    /// invisible.
    pub config_hash: String,
    /// Whether it is connected.
    pub connection: Connection,
    /// How long the current connection has been open.
    pub session_age_secs: Option<u64>,
    /// How long until the handover begins.
    pub next_handover_in_secs: Option<u64>,
    /// How many subscriptions the venue is delivering.
    pub subs_held: usize,
    /// How many were declared.
    pub subs_declared: usize,
    /// How many the venue refused.
    pub subs_refused: usize,
    /// **The venue's own limit on what capture may follow** (`watchlist-api`),
    /// in subscriptions, where the venue states one; `subs_declared` is what
    /// is in use against it. galata-markets refuses an add that would pass it.
    pub subscription_limit: Option<usize>,
    /// What one more instrument costs against that limit, in subscriptions.
    pub subscriptions_per_instrument: usize,
    /// **How long the counting window has been open**, which is every pair's
    /// `count` denominator.
    ///
    /// One window for all of them: per pair, each rolled on its own schedule
    /// and two counts were over different spans without saying so.
    ///
    /// **Truncated to whole seconds**, like the other durations here, so a
    /// count covers up to a second more than this states — 2.4% at a
    /// thirty-seven second window, and less as it fills. Said rather than
    /// hidden: a denominator with an unstated error is the thing this field
    /// exists to remove.
    pub count_window_secs: u64,
    /// When the buffer was last committed.
    pub last_flush_micros: Option<i64>,
    /// **Payloads received and not yet durable.**
    ///
    /// The live size of the window a crash would convert into a gap — the one
    /// number here that is a direct measure of standing risk.
    pub buffered: usize,
    /// **Events the sink dropped** because it could not keep up.
    ///
    /// Zero for a sink that cannot drop. A non-zero value here is the one
    /// number that says the stream is behind the record — and the record is
    /// still complete, which is why capture did not stop for it.
    pub sink_dropped: u64,
    /// A walk, while one is running — **absent otherwise**, so a long backfill
    /// is visible rather than silent and a finished one leaves nothing stale.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub walking: Option<WalkStatus>,
    /// The request weight spent and the venue's refusals for pace.
    pub requests: RequestStatus,
    /// What the declared history asked at boot, per instrument and walked
    /// width — **absent where no width is walked**.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub walked: Vec<WalkedWidth>,
    /// Every pair the process knows about, declared or merely seen.
    pub pairs: Vec<PairStatus>,
    /// Instruments that left the set while this process ran — **absent while
    /// there are none**, so the snapshot of a venue whose instruments never
    /// expire is byte for byte what it was before this field existed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub left: Vec<LeftStatus>,
    /// The shared watchlist, where this capture follows one — **absent
    /// otherwise** (`venue-instrument-set`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watchlist: Option<WatchlistStatus>,
    /// What is staged and not yet in the archive, where capture stages
    /// (`stage-capture-segments-in-its-volume`) — **absent otherwise**, so an
    /// unstaged capture's snapshot is what it was.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staging: Option<StagingStatus>,
}

/// What capture holds in staging: durable, and not yet in the archive.
///
/// A promotion that keeps failing shows here as payloads growing, an oldest
/// receipt that does not move and an error, before the volume fills.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct StagingStatus {
    /// Payloads and failure rows staged.
    pub staged_payloads: usize,
    /// Bytes of the staged segments.
    pub staged_bytes: u64,
    /// The receipt of the oldest staged payload.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oldest_staged_micros: Option<i64>,
    /// When a promotion last succeeded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_promoted_micros: Option<i64>,
    /// Why the last promotion failed, until one succeeds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub promote_error: Option<String>,
    /// Staged segments set aside since this process started because they
    /// did not read: their rows are not in the archive. Absent at zero.
    #[serde(skip_serializing_if = "is_zero")]
    pub set_aside: usize,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// What this capture makes of the shared watchlist.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct WatchlistStatus {
    /// Whether its first snapshot has been had. Until it has, only the
    /// declared set is captured.
    pub read: bool,
    /// Why the watch is down, while it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lost: Option<String>,
    /// How many entries are followed beside the declared set.
    pub followed: usize,
    /// Each entry not followed, and why.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub not_followed: Vec<NotFollowed>,
}

/// One watchlist entry not followed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct NotFollowed {
    /// Its key: `<venue>.<dex>.<name>`.
    pub key: String,
    /// In plain words.
    pub reason: String,
}

impl Status {
    /// As JSON.
    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).unwrap_or_else(|e| format!("{{\"error\":\"{e}\"}}"))
    }
}

/// The local status file.
///
/// Written **before** the snapshot is emitted, because this is the surface that
/// answers when the sink does not.
#[derive(Debug, Clone)]
pub struct StatusFile {
    path: PathBuf,
}

impl StatusFile {
    /// The file one process writes: one per venue, so two processes sharing a
    /// directory do not overwrite each other.
    pub fn new(dir: &Path, venue: &Venue) -> StatusFile {
        StatusFile {
            path: dir.join(format!("datawatch-{venue}.json")),
        }
    }

    /// A file named for a process that is not a venue's capture: the ledger's
    /// is `ledger-<venue>.json`, beside capture's own.
    pub fn named(dir: &Path, name: &str) -> StatusFile {
        StatusFile {
            path: dir.join(format!("{name}.json")),
        }
    }

    /// Where it lands.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Write it.
    ///
    /// Through a temporary and a rename, the same discipline the record uses: a
    /// reader must never see half a snapshot, and a dashboard polling this file
    /// will eventually read it mid-write otherwise.
    pub fn write(&self, json: &str) -> std::io::Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let temp = self.path.with_extension("json.writing");
        std::fs::write(&temp, json)?;
        std::fs::rename(&temp, &self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status() -> Status {
        Status {
            venue: Venue::new("hyperliquid").unwrap(),
            observed_at_micros: 1_000,
            build: "galata-datawatch 0.1.0".into(),
            started_at_micros: 0,
            config_hash: "abc".into(),
            connection: Connection::Connected,
            session_age_secs: Some(10),
            next_handover_in_secs: Some(470),
            subs_held: 6,
            subs_declared: 6,
            subs_refused: 0,
            subscription_limit: None,
            subscriptions_per_instrument: 3,
            count_window_secs: 60,
            last_flush_micros: Some(900),
            buffered: 3,
            sink_dropped: 0,
            walking: None,
            requests: RequestStatus::default(),
            walked: Vec::new(),
            pairs: vec![PairStatus {
                ticker: Ticker::new("BTC").unwrap(),
                series: Series::Quotes,
                state: PairState::Live,
                last_recv_micros: Some(990),
                last_event_micros: Some(980),
                count: 42,
                reason: None,
            }],
            left: Vec::new(),
            watchlist: None,
            staging: None,
        }
    }

    /// **The health judge reads what capture writes**
    /// (`judge-subscriptions-per-connection`, task 1.2): a status just after a
    /// handover, short of its declared count, is graced by its connection's
    /// age; the same status four minutes on is a finding. A renamed or
    /// reshaped `session_age_secs` fails here, not on the deployment.
    #[test]
    fn the_health_judge_graces_a_connection_capture_states_as_just_opened() {
        const S: i64 = 1_000_000;
        let now = 1_795_859_280_000_000;
        let judged_short = |s: &Status| {
            let reports = crate::health::Reports {
                captures: vec![(
                    "hyperliquid".into(),
                    Some(serde_json::from_str(&s.to_json()).unwrap()),
                )],
                ledgers: Vec::new(),
                starts: Vec::new(),
                record: None,
                snapshot_secs: 300,
                events_secs: None,
                paper: None,
                algo_records: None,
                execs: Vec::new(),
                state_sync: None,
                ..Default::default()
            };
            serde_json::to_string(&crate::health::judge(&reports, now))
                .unwrap()
                .contains("capture:hyperliquid/subscriptions")
        };
        let mut s = status();
        s.observed_at_micros = now - S;
        s.started_at_micros = now - 4 * 3_600 * S;
        s.subs_held = 7;
        s.subs_declared = 27;
        s.session_age_secs = Some(5);
        assert!(!judged_short(&s), "five seconds after a handover");
        s.session_age_secs = Some(4 * 60);
        assert!(judged_short(&s), "four minutes on, still short");
        s.connection = Connection::Down;
        s.session_age_secs = None;
        let written: serde_json::Value = serde_json::from_str(&s.to_json()).unwrap();
        assert!(
            written
                .get("session_age_secs")
                .is_some_and(serde_json::Value::is_null),
            "written as null, not left out"
        );
        assert!(
            !judged_short(&s),
            "no connection: the disconnected finding's to say"
        );
    }

    #[test]
    fn an_instrument_that_left_is_named_with_its_reason_and_time() {
        let mut s = status();
        // Absent while nothing has left: a venue whose instruments never
        // expire writes the snapshot it always wrote.
        assert!(!s.to_json().contains("\"left\""));
        s.left.push(LeftStatus {
            ticker: Ticker::new("BTC-20261124-75000-P").unwrap(),
            reason: "expired".into(),
            at_micros: 1_795_507_200_000_000,
        });
        let json: serde_json::Value = serde_json::from_str(&s.to_json()).unwrap();
        assert_eq!(json["left"][0]["ticker"], "BTC-20261124-75000-P");
        assert_eq!(json["left"][0]["reason"], "expired");
        assert_eq!(json["left"][0]["at_micros"], 1_795_507_200_000_000_i64);
    }

    #[test]
    fn no_field_is_a_verdict() {
        // A threshold inside the capture process cannot be changed without a
        // deploy, and is wrong for the next instrument anyway.
        let json = status().to_json();
        for verdict in [
            "healthy",
            "unhealthy",
            "ok\"",
            "severity",
            "alarm",
            "alert",
            "warning",
            "critical",
            "degraded",
        ] {
            assert!(
                !json.to_lowercase().contains(verdict),
                "{verdict:?} is a judgement, and this surface does not make them:\n{json}"
            );
        }
    }

    #[test]
    fn both_clocks_are_reported() {
        // The difference between them is the number that matters, and a
        // surface reporting one of them cannot produce it.
        let s = status();
        assert!(s.pairs[0].last_recv_micros.is_some());
        assert!(s.pairs[0].last_event_micros.is_some());
    }

    #[test]
    fn the_standing_risk_is_reported() {
        assert_eq!(status().buffered, 3);
    }

    #[test]
    fn the_local_file_answers_when_the_sink_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let file = StatusFile::new(dir.path(), &Venue::new("hyperliquid").unwrap());
        file.write(&status().to_json()).unwrap();

        let read = std::fs::read_to_string(file.path()).unwrap();
        assert!(read.contains("hyperliquid"));
        assert!(read.contains("\"buffered\": 3"));
    }

    #[test]
    fn a_partial_snapshot_is_never_visible() {
        // Through a temporary and a rename, the same discipline the record
        // uses: a dashboard polling this file will otherwise read it mid-write.
        let dir = tempfile::tempdir().unwrap();
        let file = StatusFile::new(dir.path(), &Venue::new("hyperliquid").unwrap());
        file.write(&status().to_json()).unwrap();
        file.write(&status().to_json()).unwrap();

        let leftovers: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".writing"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    #[test]
    fn two_venues_do_not_share_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let a = StatusFile::new(dir.path(), &Venue::new("hyperliquid").unwrap());
        let b = StatusFile::new(dir.path(), &Venue::new("rh-crypto").unwrap());
        assert_ne!(a.path(), b.path());
    }

    #[test]
    fn a_state_is_not_a_judgement() {
        // `Stale` says nothing arrived in the window. It does not say that is
        // wrong — a quiet instrument at four in the morning is stale and fine.
        assert_eq!(PairState::Stale.as_str(), "stale");
        assert_eq!(PairState::NotSubscribed.as_str(), "not_subscribed");
    }

    #[test]
    fn no_walk_means_no_walk_field() {
        // An absent field is the honest answer. A WalkStatus left behind from
        // the last walk would claim a backfill an hour after it finished.
        let json = status().to_json();
        assert!(!json.contains("walking"), "{json}");
    }

    #[test]
    fn a_running_walk_appears_and_is_not_a_verdict() {
        let mut s = status();
        s.walking = Some(WalkStatus {
            series: Series::Candles,
            interval_micros: 60_000_000,
            from_micros: 1_000,
            to_micros: 9_000,
            reached_micros: 4_000,
            requests_made: 12,
        });
        let json = s.to_json();
        assert!(json.contains("\"walking\""), "{json}");
        assert!(json.contains("\"reached_micros\": 4000"), "{json}");
        for verdict in ["behind", "stuck", "healthy", "slow", "degraded"] {
            assert!(
                !json.to_lowercase().contains(verdict),
                "{verdict:?}:\n{json}"
            );
        }
    }

    #[test]
    fn the_weight_of_a_quiet_minute_is_stated_and_no_refusal_time_is() {
        let json = serde_json::to_value(status()).unwrap();
        let requests = &json["requests"];
        assert_eq!(requests["weight_last_minute"], 0, "0, not left out");
        assert_eq!(requests["weight_since_start"], 0);
        assert_eq!(requests["refusals"], 0);
        assert!(requests.get("last_refusal_micros").is_none());
        for purpose in ["walk", "history", "gap", "settle", "reference"] {
            assert_eq!(requests["by_purpose"][purpose], 0, "{purpose}");
        }
        assert!(
            json.get("walked").is_none(),
            "absent where nothing is walked"
        );
    }
}
