//! **`/v1/health`: the deployment's health, judged when asked**
//! (`add-service-health-monitoring`, design D1, D4 and D9).
//!
//! Each service's latest report, gathered here and judged by
//! [`galata_datawatch::health::judge`]:
//! - capture's, as galata-markets already follows it on the bus;
//! - each ledger's status and fold report, the launcher's start records and
//!   the record judge's report, from the status folder, read-only.
//!
//! **Open, as `/health` is.** galata-markets is published on the tailnet
//! only, and a finding names no address, identifier or amount. The answer is
//! the judgement alone, never a status document.

use std::path::PathBuf;

use axum::Json;
use axum::extract::State;
use galata_datawatch::config::Config;
use galata_datawatch::health::{Judgement, LedgerReports, Reports, judge};

use crate::Shared;

/// Where the reports are, and what the configuration says to expect.
#[derive(Debug, Clone, Default)]
pub struct Sources {
    /// The status folder, read-only.
    pub status: PathBuf,
    /// Each declared capture's venue.
    pub captures: Vec<String>,
    /// Each venue the ledger's accounts name.
    pub ledgers: Vec<String>,
    /// The ledger's snapshot cadence, in seconds.
    pub snapshot_secs: u64,
    /// The ledger's events cadence, where declared.
    pub events_secs: Option<u64>,
    /// Each venue galata-exec trades (`add-hyperliquid-algo-execution`).
    pub execs: Vec<String>,
}

impl Sources {
    /// From the deployment's configuration.
    pub fn from_config(config: &Config) -> Sources {
        let mut ledgers: Vec<String> = config
            .ledger
            .iter()
            .flat_map(|l| l.account.values().map(|a| a.venue.clone()))
            .collect();
        ledgers.sort();
        ledgers.dedup();
        Sources {
            status: config.paths.status.clone(),
            captures: config.venue.keys().cloned().collect(),
            ledgers,
            snapshot_secs: config.ledger.as_ref().map_or(0, |l| l.snapshot_secs),
            events_secs: config.ledger.as_ref().and_then(|l| l.events_secs),
            execs: config.exec.iter().flat_map(|t| t.keys().cloned()).collect(),
        }
    }
}

/// Every report, as it stands now. A report that cannot be read this moment
/// is the copy last read, for ten seconds (`keep-last-status-read`): it is
/// judged as any report is, by what it states and how old that is.
pub fn reports(markets: &crate::Markets) -> Reports {
    let sources = &markets.health;
    let folder = sources.status.as_path();
    let now = crate::now_micros();
    let kept = &markets.status_files;
    // A status document in the folder, where it exists and is JSON.
    let document = |name: &str| kept.read(folder, name, now);
    let starts = kept
        .names(folder, "service-", now)
        .iter()
        .filter_map(|name| document(name))
        .collect();
    let paper_report = document(galata_datawatch::health::PAPER_REPORT);
    Reports {
        captures: sources
            .captures
            .iter()
            .map(|venue| {
                let status = markets.statuses.of(venue).map(|s| s.as_report());
                (venue.clone(), status)
            })
            .collect(),
        ledgers: sources
            .ledgers
            .iter()
            .map(|venue| LedgerReports {
                venue: venue.clone(),
                status: document(&format!("ledger-{venue}.json")),
                fold: document(&format!("ledger-fold-{venue}.json")),
            })
            .collect(),
        starts,
        record: document(&format!("{}.json", galata_datawatch::watch::REPORT_NAME)),
        snapshot_secs: sources.snapshot_secs,
        events_secs: sources.events_secs,
        // galata-paper, where it is deployed: its launcher's start record,
        // or its own report, is in the folder (`add-paper-trading`).
        paper: (paper_report.is_some()
            || folder
                .join(galata_datawatch::health::PAPER_REPORT)
                .is_file()
            || folder.join("service-paper.json").is_file())
        .then_some(paper_report),
        // How the algo records are followed, where galata-markets is on the
        // bus (`add-algo-runner`).
        algo_records: markets.bus.as_ref().and(markets.algos.following()),
        // galata-exec and its guard, by venue (`add-hyperliquid-algo-execution`).
        execs: sources
            .execs
            .iter()
            .map(|venue| galata_datawatch::health::ExecReports {
                venue: venue.clone(),
                exec: document(&format!("exec-{venue}.json")),
                guard: document(&format!("exec-guard-{venue}.json")),
            })
            .collect(),
        // What the start made of the state folder (add-state-backup).
        state_sync: markets
            .state_sync
            .as_ref()
            .and_then(|s| serde_json::to_value(s).ok()),
        // Each backup job's report, the live copy's lag and the restore
        // test's report (add-state-backup).
        backups: kept
            .names(folder, "backup-", now)
            .iter()
            .filter_map(|name| document(name))
            .collect(),
        backup_copy: markets.backup_copy.lags(),
        restore_test: document(galata_datawatch::health::RESTORE_TEST_REPORT),
    }
}

/// `GET /v1/health`: the judgement, as of the request.
pub async fn health_route(State(markets): State<Shared>) -> Json<Judgement> {
    Json(judge(&reports(&markets), crate::now_micros()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::VenueStatus;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use std::sync::Arc;
    use tower::ServiceExt;

    /// A deployment of one capture and one ledger, its status folder written
    /// as the services write it.
    fn deployment() -> (tempfile::TempDir, Shared) {
        let dir = tempfile::tempdir().unwrap();
        let status = dir.path().join("status");
        std::fs::create_dir_all(&status).unwrap();
        let now = crate::now_micros();
        std::fs::write(
            status.join("ledger-derive-xyz.json"),
            serde_json::json!({
                "venue": "derive-xyz", "at_micros": now - 10_000_000,
                // A field no finding may repeat.
                "wallet": "0x0009000900090009000900090009000900090009",
                "held_until_micros": now + 60_000_000,
                "accounts": {"purse_s1": {"polled": true, "answered_micros": {"": now - 10_000_000}}}
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            status.join("ledger-fold-derive-xyz.json"),
            serde_json::json!({"at_micros": now - 10_000_000, "unread": []}).to_string(),
        )
        .unwrap();
        std::fs::write(
            status.join("watch.json"),
            serde_json::json!({"judged_at_micros": now - 60_000_000, "checked": 3, "findings": []})
                .to_string(),
        )
        .unwrap();
        std::fs::write(
            status.join("service-flows.json"),
            serde_json::json!({"service": "flows", "starts": [
                {"at_micros": now - 30_000_000, "outcome": "refused", "reason": "no folder at var/tape"}
            ]})
            .to_string(),
        )
        .unwrap();

        let mut markets = crate::Markets::over(dir.path().join("tape"));
        markets.statuses.take(VenueStatus {
            venue: "hyperliquid".into(),
            reported_at_micros: now - 1_000_000,
            connection: "connected".into(),
            subs_declared: 54,
            subs_held: 50,
            last_event_micros: Some(now - 1_000_000),
            pairs: vec![],
            // Neither stated: judged as an older capture, by nothing but
            // the counts.
            started_at_micros: None,
            session_age_secs: None,
            pair_reports: Vec::new(),
            subscription_limit: None,
            subscriptions_per_instrument: None,
        });
        markets.health = Sources {
            status,
            captures: vec!["hyperliquid".into()],
            ledgers: vec!["derive-xyz".into()],
            snapshot_secs: 300,
            events_secs: Some(300),
            execs: Vec::new(),
        };
        (dir, Arc::new(markets))
    }

    async fn ask(markets: Shared, path: &str, token: Option<&str>) -> (StatusCode, String) {
        let app = crate::service(crate::access::tests::stand_in(), markets);
        let mut request = Request::get(path);
        if let Some(token) = token {
            request = request.header("Authorization", format!("Bearer {token}"));
        }
        let response = app
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn health_needs_no_token_and_judges_every_declared_service() {
        let (_dir, markets) = deployment();
        let (status, body) = ask(markets, "/v1/health", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let judged: Judgement = serde_json::from_str(&body).unwrap();
        let names: Vec<&str> = judged.services.iter().map(|s| s.service.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "capture:hyperliquid",
                "flows",
                "ledger:derive-xyz",
                "record"
            ],
            "{body}"
        );
        let ids: Vec<&str> = judged
            .services
            .iter()
            .flat_map(|s| &s.findings)
            .map(|f| f.id.as_str())
            .collect();
        for id in [
            "capture:hyperliquid/subscriptions",
            "ledger:derive-xyz/held",
            "flows/refused",
        ] {
            assert!(ids.contains(&id), "{id} in {ids:?}");
        }
    }

    /// `keep-last-status-read`: a report being replaced is missing to this
    /// container for a moment, and the service is judged from the copy last
    /// read; one that stays missing is not reporting, and a report whose own
    /// heartbeat is too old is not reporting whatever is kept.
    #[tokio::test]
    async fn a_report_missing_for_a_moment_is_judged_as_it_last_read() {
        let (dir, markets) = deployment();
        let mut with_exec = crate::Markets::over(dir.path().join("tape"));
        with_exec.health = Sources {
            execs: vec!["hyperliquid".into()],
            ..markets.health.clone()
        };
        let markets: Shared = Arc::new(with_exec);
        let report = dir.path().join("status/exec-hyperliquid.json");
        let beating = |ago_ms: i64| {
            let now_ms = crate::now_micros() / 1_000;
            std::fs::write(
                &report,
                serde_json::json!({"heartbeat_ms": now_ms - ago_ms, "accounts": {}}).to_string(),
            )
            .unwrap();
        };
        let not_reporting = |markets: Shared| async move {
            let (_, body) = ask(markets, "/v1/health", None).await;
            body.contains("exec:hyperliquid/not-reporting")
        };

        beating(2_000);
        assert!(!not_reporting(markets.clone()).await);
        // Missing for a moment: judged from the copy.
        std::fs::remove_file(&report).unwrap();
        assert!(!not_reporting(markets.clone()).await);
        // Gone: not reporting, as before.
        markets
            .status_files
            .keep_for(std::time::Duration::from_millis(50));
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        assert!(not_reporting(markets.clone()).await);
        // Stopped: its own heartbeat says so, while the file stands and while
        // only the copy does.
        markets.status_files.keep_for(crate::status_file::KEPT);
        beating(3_600_000);
        assert!(not_reporting(markets.clone()).await);
        std::fs::remove_file(&report).unwrap();
        assert!(not_reporting(markets.clone()).await);
    }

    #[tokio::test]
    async fn the_answer_holds_the_judgement_and_no_status_document() {
        let (_dir, markets) = deployment();
        let (_, body) = ask(markets, "/v1/health", None).await;
        assert!(!body.contains("0x0009"), "a status field leaked: {body}");
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, vec!["at_micros", "services", "state"]);
    }

    #[tokio::test]
    async fn a_stale_backup_and_a_failed_restore_test_in_the_folder_are_judged() {
        let (dir, markets) = deployment();
        let status = dir.path().join("status");
        let now = crate::now_micros();
        std::fs::write(
            status.join("backup-records.json"),
            serde_json::json!({"repo": "records", "repository": "galata-records",
                "last_success_micros": now - 4 * 3_600_000_000_i64,
                "last_failure": [now - 60_000_000, "restic exited 1: the backup host did not answer"],
                "written_micros": now - 60_000_000})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            status.join("restore-test.json"),
            serde_json::json!({"ran_micros": now - 3_600_000_000_i64, "ok": false,
                "failed_step": "read the ledger record", "why": "no record"})
            .to_string(),
        )
        .unwrap();
        let (_, body) = ask(markets, "/v1/health", None).await;
        assert!(body.contains("backup:records/stale"), "{body}");
        assert!(body.contains("backup:restore-test/failed"), "{body}");
    }

    #[tokio::test]
    async fn every_other_route_still_needs_a_token_and_health_is_unchanged() {
        let (_dir, markets) = deployment();
        let (refused, _) = ask(markets.clone(), "/v1/venues", None).await;
        assert_eq!(refused, StatusCode::UNAUTHORIZED);
        let (served, _) = ask(
            markets.clone(),
            "/v1/venues",
            Some("stand-in-token-for-operator"),
        )
        .await;
        assert_eq!(served, StatusCode::OK);
        let (status, body) = ask(markets, "/health", None).await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "ok\n"));
    }
}
