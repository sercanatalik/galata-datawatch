//! **Each algo's runner status, served beside its record**
//! (`add-controlroom-algos`, `algo-status`).
//!
//! A runner writes `algo-<name>.json` to the status folder, and its service
//! `service-algo-<name>.json` with its recent starts. Nothing else says how a
//! runner stands: its bus identity is read-only. galata-markets reads both
//! files, behind a short cache, and states two judgements of its own:
//!
//! ```text
//!   freshness   fresh   written within the allowance
//!               stale   written longer ago: the runner has stopped, or hangs
//!               never   no report at all
//!
//!   follows     yes      a fresh report agrees with the record on enabled
//!                        and on paused
//!               no       a fresh report disagrees: the runner has not
//!                        followed the last switch yet
//!               unknown  no fresh report, or one from a runner that states
//!                        no pause while the record is paused
//! ```
//!
//! **A status holds nothing of the book.** Only the fields named here are
//! served, each by name: a field a report gains later is not passed on.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::algos::Record;

/// The default of `[markets] algo_report_allowance_secs`: three of a
/// runner's 10 s reports.
pub const ALLOWANCE_SECS: u64 = 30;

/// How long one read of an algo's files answers every request.
const KEPT: Duration = Duration::from_secs(1);

/// How many of the service's starts are served, the newest last.
const STARTS: usize = 5;

/// What the status folder holds of one algo.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Files {
    /// The runner's report, where one was read.
    pub report: Option<Value>,
    /// The service's start record, where one was read.
    pub service: Option<Value>,
}

/// The files of each algo, as last read.
#[derive(Debug, Clone, Default)]
pub struct Cache {
    read: Arc<Mutex<HashMap<String, (Instant, Files)>>>,
}

/// One file as JSON: `Ok(None)` where there is none, `Err` where it cannot be
/// read whole (a write in progress).
fn file(path: &Path) -> Result<Option<Value>, ()> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
            .map(Some)
            .map_err(|_| ()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(()),
    }
}

impl Cache {
    /// **An algo's files**, read at most once a second. A file that cannot be
    /// read whole keeps what was read of it last, so a report caught
    /// mid-write never reads as a runner that never reported.
    pub fn files(&self, status: &Path, name: &str) -> Files {
        let mut read = self.read.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((at, files)) = read.get(name)
            && at.elapsed() < KEPT
        {
            return files.clone();
        }
        let last = read.get(name).map(|(_, f)| f.clone()).unwrap_or_default();
        let files = Files {
            report: file(&status.join(format!("algo-{name}.json"))).unwrap_or(last.report),
            service: file(&status.join(format!("service-algo-{name}.json")))
                .unwrap_or(last.service),
        };
        read.insert(name.to_string(), (Instant::now(), files.clone()));
        files
    }
}

/// **An algo's status as served**: the report's fields by name, the service's
/// recent starts, and the two judgements.
pub fn status(record: &Record, files: &Files, now_micros: i64, allowance: Duration) -> Value {
    let starts: Vec<Value> = files
        .service
        .as_ref()
        .and_then(|s| s["starts"].as_array())
        .map(|all| {
            all.iter()
                .filter(|s| s["at_micros"].is_i64())
                .map(|s| json!({ "at_micros": s["at_micros"], "outcome": s["outcome"].as_str() }))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let starts = starts[starts.len().saturating_sub(STARTS)..].to_vec();
    let Some(report) = files.report.as_ref().filter(|r| r.is_object()) else {
        return json!({ "freshness": "never", "follows": "unknown", "starts": starts });
    };
    let written = report["written_at_micros"].as_i64();
    let fresh = written.is_some_and(|w| {
        now_micros.saturating_sub(w) <= i64::try_from(allowance.as_micros()).unwrap_or(i64::MAX)
    });
    let enabled = report["enabled"].as_bool();
    // A runner from before pauses existed states none.
    let paused = report["paused"].as_bool();
    let follows = match (fresh, enabled, paused) {
        (false, _, _) | (_, None, _) => "unknown",
        (true, Some(e), _) if e != record.enabled => "no",
        (true, Some(_), Some(p)) if p != record.paused => "no",
        (true, Some(_), None) if record.paused => "unknown",
        (true, Some(_), _) => "yes",
    };
    let last_order = report["last_order"].as_object().map(|o| {
        json!({
            "client_order_id": o.get("client_order_id").and_then(Value::as_str),
            "status": o.get("status").and_then(Value::as_str),
        })
    });
    let last_failure = report["last_failure"].as_object().map(|f| {
        json!({
            "at_micros": f.get("at_micros").and_then(Value::as_i64),
            "what": f.get("what").and_then(Value::as_str),
        })
    });
    // The algo's own check of each order it tracks (`algo-status`): its
    // client id, the venue client id it was sent under where the record
    // gives the algo's number, the check and since when, each by name. A
    // runner from before checks states none: `null`, apart from an algo
    // that tracks no order, `[]`.
    let checks = report["checks"].as_array().map(|all| {
        all.iter()
            .filter_map(|c| {
                let id = c["client_order_id"].as_str()?;
                let cloid = record.number.and_then(|number| {
                    galata_wire::algo_id::AlgoId::from_runner_id(number, id)
                        .ok()
                        .map(|a| a.to_cloid())
                });
                Some(json!({
                    "client_order_id": id,
                    "cloid": cloid,
                    "check": c["check"].as_str(),
                    "since_micros": c["since_micros"].as_i64(),
                }))
            })
            .collect::<Vec<_>>()
    });
    json!({
        "freshness": if fresh { "fresh" } else { "stale" },
        "follows": follows,
        "checks": checks,
        "written_at_micros": written,
        "run": report["run"].as_str(),
        "phase": report["phase"].as_str(),
        "enabled": enabled,
        "paused": paused,
        "last_market_micros": report["last_market_micros"].as_i64(),
        "last_order": last_order,
        "last_failure": last_failure,
        "starts": starts,
    })
}

/// An algo's status, from the status folder as it stands.
pub fn of(markets: &crate::Markets, name: &str, record: &Record) -> Value {
    let files = markets.algo_status.files(&markets.health.status, name);
    status(
        record,
        &files,
        crate::now_micros(),
        Duration::from_secs(markets.algo_report_allowance_secs),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_000_000_000_000;
    const SEC: i64 = 1_000_000;

    fn record(enabled: bool, paused: bool) -> Record {
        serde_json::from_value(json!({
            "strategy": "s1", "alias": "p1", "token_sha256": "0".repeat(64),
            "enabled": enabled, "paused": paused, "changed_by": "operator", "changed_at": 1,
        }))
        .unwrap()
    }

    fn report(ago_secs: i64, enabled: bool, paused: Option<bool>) -> Value {
        let mut r = json!({
            "name": "a1", "run": "r1", "enabled": enabled, "phase": "running",
            "last_market_micros": NOW - SEC,
            "last_order": {"client_order_id": "a1-r1-1", "status": "accepted"},
            "last_failure": null,
            "written_at_micros": NOW - ago_secs * SEC,
        });
        if let Some(p) = paused {
            r["paused"] = json!(p);
            r["counters"] = json!({"stops": 2});
        }
        r
    }

    fn served(record: &Record, report: Option<Value>) -> Value {
        let files = Files {
            report,
            service: None,
        };
        status(record, &files, NOW, Duration::from_secs(ALLOWANCE_SECS))
    }

    #[test]
    fn a_running_algo_reads_fresh_and_followed_with_the_time_it_was_written() {
        let s = served(&record(true, false), Some(report(4, true, Some(false))));
        assert_eq!(s["freshness"], "fresh");
        assert_eq!(s["follows"], "yes");
        assert_eq!(s["phase"], "running");
        assert_eq!(s["run"], "r1");
        assert_eq!(s["written_at_micros"], NOW - 4 * SEC);
        assert_eq!(s["last_order"]["client_order_id"], "a1-r1-1");
        assert_eq!(s["last_order"]["status"], "accepted");
        assert!(s["last_failure"].is_null());
    }

    #[test]
    fn a_runner_that_has_stopped_reads_stale_with_its_time_and_follows_unknown() {
        let s = served(&record(true, false), Some(report(240, true, Some(false))));
        assert_eq!(s["freshness"], "stale");
        assert_eq!(s["follows"], "unknown");
        assert_eq!(s["written_at_micros"], NOW - 240 * SEC);
        // The allowance itself is still fresh; a second more is not.
        let at = served(&record(true, false), Some(report(30, true, Some(false))));
        assert_eq!(at["freshness"], "fresh");
        let past = served(&record(true, false), Some(report(31, true, Some(false))));
        assert_eq!(past["freshness"], "stale");
    }

    #[test]
    fn a_record_with_no_runner_yet_reads_never_reported() {
        let s = served(&record(false, false), None);
        assert_eq!(s["freshness"], "never");
        assert_eq!(s["follows"], "unknown");
        assert_eq!(s["starts"], json!([]));
    }

    #[test]
    fn a_switch_not_yet_followed_is_said_to() {
        // Disabled a moment ago, the runner still reading enabled.
        let s = served(&record(false, false), Some(report(2, true, Some(false))));
        assert_eq!(s["follows"], "no");
        // Paused a moment ago, the runner still reading unpaused.
        let s = served(&record(true, true), Some(report(2, true, Some(false))));
        assert_eq!(s["follows"], "no");
        let s = served(&record(true, true), Some(report(2, true, Some(true))));
        assert_eq!(s["follows"], "yes");
    }

    #[test]
    fn a_report_from_before_pauses_is_read_and_states_no_pause() {
        let s = served(&record(true, false), Some(report(2, true, None)));
        assert_eq!(s["freshness"], "fresh");
        assert!(s["paused"].is_null(), "an older runner states none");
        assert_eq!(s["follows"], "yes");
        let s = served(&record(true, true), Some(report(2, true, None)));
        assert_eq!(s["follows"], "unknown", "it cannot say it follows a pause");
    }

    #[test]
    fn a_status_serves_only_the_fields_it_names() {
        let mut r = report(2, true, Some(false));
        r["position"] = json!("1.5");
        r["cash"] = json!("100000");
        r["token_sha256"] = json!("abc");
        r["last_order"]["price"] = json!("101.5");
        r["last_order"]["size"] = json!("2");
        let s = served(&record(true, false), Some(r));
        let text = s.to_string();
        for word in ["position", "cash", "token", "price", "size", "counters"] {
            assert!(!text.contains(word), "{word} in {text}");
        }
        let names: Vec<&String> = s.as_object().unwrap().keys().collect();
        assert_eq!(
            names,
            [
                "checks",
                "enabled",
                "follows",
                "freshness",
                "last_failure",
                "last_market_micros",
                "last_order",
                "paused",
                "phase",
                "run",
                "starts",
                "written_at_micros"
            ]
        );
    }

    #[test]
    fn each_tracked_orders_check_is_served_and_none_from_a_runner_before_checks() {
        // algo-status: a cancel not confirmed is served with its since.
        let mut r = report(2, true, Some(false));
        r["checks"] = json!([{
            "client_order_id": "a1-r1-4", "check": "cancel_unconfirmed",
            "since_micros": NOW - 40 * SEC, "size": "2", "price": "101.5"
        }]);
        let s = served(&record(true, false), Some(r));
        assert_eq!(s["checks"][0]["client_order_id"], "a1-r1-4");
        assert_eq!(s["checks"][0]["check"], "cancel_unconfirmed");
        assert_eq!(s["checks"][0]["since_micros"], NOW - 40 * SEC);
        // A check holds no size or price, whatever the report holds.
        let text = s["checks"].to_string();
        assert!(!text.contains("size") && !text.contains("price"), "{text}");
        // A runner from before checks: none stated.
        let before = served(&record(true, false), Some(report(2, true, Some(false))));
        assert_eq!(before["checks"], Value::Null);
    }

    #[test]
    fn the_newest_starts_are_served_and_a_malformed_file_is_tolerated() {
        let starts: Vec<Value> = (0..8)
            .map(|i| json!({"at_micros": i, "outcome": "started", "pid": 7}))
            .collect();
        let files = Files {
            report: Some(report(2, true, Some(false))),
            service: Some(json!({"service": "algo-a1", "starts": starts})),
        };
        let s = status(&record(true, false), &files, NOW, Duration::from_secs(30));
        let served: Vec<i64> = s["starts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["at_micros"].as_i64().unwrap())
            .collect();
        assert_eq!(served, [3, 4, 5, 6, 7]);
        assert!(!s.to_string().contains("pid"));
        // A report that is no object, and a service file of another shape.
        let odd = Files {
            report: Some(json!([1, 2])),
            service: Some(json!({"starts": "none"})),
        };
        let s = status(&record(true, false), &odd, NOW, Duration::from_secs(30));
        assert_eq!(s["freshness"], "never");
    }

    #[test]
    fn a_file_caught_mid_write_keeps_what_was_read_last() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("algo-a1.json");
        let cache = Cache::default();
        assert_eq!(cache.files(dir.path(), "a1"), Files::default());
        std::fs::write(&path, report(1, true, Some(false)).to_string()).unwrap();
        // Within the second, the first read still answers.
        assert_eq!(cache.files(dir.path(), "a1").report, None);
        let aged = |cache: &Cache| {
            let mut read = cache.read.lock().unwrap();
            let entry = read.get_mut("a1").unwrap();
            entry.0 = Instant::now().checked_sub(KEPT * 2).unwrap();
        };
        aged(&cache);
        let whole = cache.files(dir.path(), "a1");
        assert_eq!(whole.report.as_ref().unwrap()["run"], "r1");
        std::fs::write(&path, "{\"name\": \"a1\", \"ru").unwrap();
        aged(&cache);
        assert_eq!(cache.files(dir.path(), "a1"), whole, "the partial file");
        std::fs::remove_file(&path).unwrap();
        aged(&cache);
        assert_eq!(cache.files(dir.path(), "a1").report, None, "removed");
    }
}
