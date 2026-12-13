//! **The runner's report**: `algo-<name>.json` in the status folder
//! (design D13), rewritten whole on each change and at most every 5 s, and
//! every 10 s whether or not anything changed: **a heartbeat**, so that a
//! reader can tell a quiet runner from one that has stopped.
//!
//! It says whether the algo is enabled and running, when it last heard the
//! market, its last order's client id and answer, and its last failure. **It
//! holds no size, price or cash**: the status folder is read by the
//! deployment's health, and a report is no place for the book. Its only
//! numbers are times, the counts of the counters the algo declared, and the
//! algo's params: their declaration and the values it runs with
//! (`add-algo-params`), which are settings, not the book.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;

/// How often the report is written at most.
pub const EVERY: Duration = Duration::from_secs(5);

/// How often it is written though nothing changed.
pub const HEARTBEAT: Duration = Duration::from_secs(10);

/// The last order sent, by its id and what galata-markets answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LastOrder {
    /// Its client id, or `cancel_all`.
    pub client_order_id: String,
    /// `accepted`, `repeat`, `refused` or `unanswered`.
    pub status: String,
}

/// The last failure, by its time and what it was.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LastFailure {
    /// When.
    pub at_micros: i64,
    /// What.
    pub what: String,
}

/// **An algo's params as reported**: its declaration and the values in use.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Params {
    /// What it declared.
    pub declared: Vec<galata_wire::params::ParamSpec>,
    /// Each param's value in use, by class or instrument where set so.
    pub in_use: galata_wire::params::Values,
}

/// **The report.**
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Report {
    /// The algo.
    pub name: String,
    /// Its run, as its client ids carry it.
    pub run: String,
    /// Whether its record says enabled.
    pub enabled: bool,
    /// Whether its record says paused.
    pub paused: bool,
    /// `disabled`, `starting` or `running`.
    pub phase: String,
    /// When it last received market data.
    pub last_market_micros: Option<i64>,
    /// Its last order.
    pub last_order: Option<LastOrder>,
    /// Its last failure.
    pub last_failure: Option<LastFailure>,
    /// **The last reset it was handed** (`resync-algo-to-venue`): the
    /// instrument whose position was resynced to the venue's, and when.
    /// Never a size or a price.
    pub last_reset: Option<LastReset>,
    /// Each counter the algo declared, with its count since the run began.
    pub counters: BTreeMap<String, u64>,
    /// **Its params** (`add-algo-params`): what it declared and the value of
    /// each it runs with. Always present, empty for an algo that declares
    /// none, so that a reader can tell it from a runner that predates params.
    pub params: Params,
    /// **Its own check of each order it tracks** (`algo-runner`, "The
    /// runner reports its tracked orders' checks"): client id, check and
    /// since when; an ended order leaves it. Empty for an algo that tracks
    /// none. Never a size or a price.
    pub checks: Vec<crate::tracked::Check>,
    /// When the report was written.
    pub written_at_micros: i64,
}

/// The last reset handed to the algo.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LastReset {
    /// The instrument, as `<venue>:<ticker>`.
    pub instrument: String,
    /// When its position was resynced.
    pub at_micros: i64,
}

/// **Where the report goes, and whether it has changed since written.**
#[derive(Debug)]
pub struct Writer {
    path: Option<PathBuf>,
    report: Report,
    dirty: bool,
    written: Option<std::time::Instant>,
}

impl Writer {
    /// A writer of `name`'s report into `folder`; `None` writes nothing.
    pub fn new(folder: Option<&Path>, name: &str, run: &str) -> Writer {
        Writer {
            path: folder.map(|f| f.join(format!("algo-{name}.json"))),
            report: Report {
                name: name.into(),
                run: run.into(),
                enabled: false,
                paused: false,
                phase: "disabled".into(),
                last_market_micros: None,
                last_order: None,
                last_failure: None,
                last_reset: None,
                counters: BTreeMap::new(),
                params: Params::default(),
                checks: Vec::new(),
                written_at_micros: 0,
            },
            dirty: true,
            written: None,
        }
    }

    /// The report as it stands.
    pub fn report(&self) -> &Report {
        &self.report
    }

    /// Change it.
    pub fn update(&mut self, change: impl FnOnce(&mut Report)) {
        let before = self.report.clone();
        change(&mut self.report);
        if self.report != before {
            self.dirty = true;
        }
    }

    /// **Write it if it changed** and the last write is [`EVERY`] old, or
    /// `now` is forced, as a failure is; **and write it unchanged** once the
    /// last write is [`HEARTBEAT`] old.
    pub fn flush(&mut self, now_micros: i64, force: bool) -> std::io::Result<()> {
        let due = self.written.is_none_or(|w| w.elapsed() >= EVERY);
        let beat = self.written.is_some_and(|w| w.elapsed() >= HEARTBEAT);
        if !(beat || self.dirty && (due || force)) {
            return Ok(());
        }
        let Some(path) = &self.path else {
            self.dirty = false;
            return Ok(());
        };
        self.report.written_at_micros = now_micros;
        let text = serde_json::to_string_pretty(&self.report).expect("a report serialises");
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, text)?;
        std::fs::rename(&tmp, path)?;
        self.dirty = false;
        self.written = Some(std::time::Instant::now());
        Ok(())
    }

    /// Make the last write `by` older than it is, for a test of what time does.
    #[cfg(test)]
    fn age(&mut self, by: Duration) {
        self.written = self
            .written
            .map(|w| w.checked_sub(by).expect("the clock reaches back"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_report_is_written_whole_and_holds_no_figure_of_the_book() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::new(Some(dir.path()), "a1", "r7");
        writer.update(|r| {
            r.enabled = true;
            r.phase = "running".into();
            r.counters.insert("stops".into(), 2);
            r.last_market_micros = Some(5);
            r.last_order = Some(LastOrder {
                client_order_id: "a1-r7-3".into(),
                status: "accepted".into(),
            });
            r.last_reset = Some(LastReset {
                instrument: "hyperliquid:GOLD".into(),
                at_micros: 7,
            });
            r.checks.push(crate::tracked::Check {
                client_order_id: "a1-r7-4".into(),
                check: "cancel_unconfirmed",
                since_micros: 9,
            });
        });
        writer.flush(10, false).unwrap();
        let text = std::fs::read_to_string(dir.path().join("algo-a1.json")).unwrap();
        let written: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(written["last_order"]["client_order_id"], "a1-r7-3");
        assert_eq!(
            written["last_reset"],
            serde_json::json!({"instrument": "hyperliquid:GOLD", "at_micros": 7})
        );
        assert_eq!(written["enabled"], true);
        assert_eq!(written["paused"], false);
        assert_eq!(written["counters"]["stops"], 2);
        assert_eq!(
            written["checks"],
            serde_json::json!([{"client_order_id": "a1-r7-4", "check": "cancel_unconfirmed", "since_micros": 9}])
        );
        // Every number in it is a time, or a declared counter's count.
        fn numbers(v: &serde_json::Value, at: &str, out: &mut Vec<String>) {
            match v {
                serde_json::Value::Number(_) => out.push(at.into()),
                serde_json::Value::Object(m) => {
                    let settings = |k: &str| k == "counters" || k == "params";
                    for (k, v) in m.iter().filter(|(k, _)| !settings(k)) {
                        numbers(v, k, out);
                    }
                }
                serde_json::Value::Array(a) => a.iter().for_each(|v| numbers(v, at, out)),
                _ => {}
            }
        }
        let mut fields = Vec::new();
        numbers(&written, "", &mut fields);
        for field in fields {
            assert!(
                field.ends_with("_micros"),
                "{field} is a figure, not a time"
            );
        }
        assert!(
            !dir.path().join("algo-a1.json.tmp").exists(),
            "renamed into place"
        );
    }

    #[test]
    fn the_report_holds_the_declared_params_and_the_values_in_use() {
        use galata_wire::params::{ParamSpec, Per, Riskier};
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::new(Some(dir.path()), "a1", "r7");
        writer.flush(1, false).unwrap();
        let read = || -> serde_json::Value {
            let text = std::fs::read_to_string(dir.path().join("algo-a1.json")).unwrap();
            serde_json::from_str(&text).unwrap()
        };
        assert_eq!(
            read()["params"],
            serde_json::json!({"declared": [], "in_use": {}}),
            "an algo declaring none says so"
        );
        writer.update(|r| {
            r.params = Params {
                declared: vec![
                    ParamSpec::usd("budget", "100")
                        .range("50", "400")
                        .per(Per::Class)
                        .riskier(Riskier::Higher),
                ],
                in_use: [(
                    "budget".to_string(),
                    serde_json::json!({"commodities": "40", "crypto": "100"}),
                )]
                .into(),
            }
        });
        writer.flush(2, true).unwrap();
        let written = read();
        assert_eq!(written["params"]["declared"][0]["name"], "budget");
        assert_eq!(written["params"]["declared"][0]["per"], "class");
        assert_eq!(written["params"]["in_use"]["budget"]["commodities"], "40");
    }

    #[test]
    fn an_unchanged_report_is_not_rewritten_and_a_change_waits_its_turn() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::new(Some(dir.path()), "a1", "r7");
        writer.flush(1, false).unwrap();
        let first = std::fs::read_to_string(dir.path().join("algo-a1.json")).unwrap();
        writer.flush(2, false).unwrap();
        assert_eq!(
            first,
            std::fs::read_to_string(dir.path().join("algo-a1.json")).unwrap(),
            "nothing changed, nothing written"
        );
        writer.update(|r| r.last_market_micros = Some(9));
        writer.flush(3, false).unwrap();
        assert_eq!(
            first,
            std::fs::read_to_string(dir.path().join("algo-a1.json")).unwrap(),
            "within 5 s of the last write"
        );
        writer.flush(4, true).unwrap();
        assert!(
            std::fs::read_to_string(dir.path().join("algo-a1.json"))
                .unwrap()
                .contains("\"last_market_micros\": 9"),
            "forced"
        );
    }

    #[test]
    fn a_quiet_runner_writes_its_report_again_with_a_later_time() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("algo-a1.json");
        let mut writer = Writer::new(Some(dir.path()), "a1", "r7");
        writer.flush(1, false).unwrap();
        let written = |path: &Path| -> i64 {
            let text = std::fs::read_to_string(path).unwrap();
            serde_json::from_str::<serde_json::Value>(&text).unwrap()["written_at_micros"]
                .as_i64()
                .unwrap()
        };
        assert_eq!(written(&path), 1);
        writer.age(EVERY);
        writer.flush(2, false).unwrap();
        assert_eq!(written(&path), 1, "unchanged, and not yet a heartbeat old");
        writer.age(HEARTBEAT);
        writer.flush(3, false).unwrap();
        assert_eq!(
            written(&path),
            3,
            "nothing changed, and it is written again"
        );
        writer.flush(4, false).unwrap();
        assert_eq!(written(&path), 3, "and not again until the next heartbeat");
    }
}
