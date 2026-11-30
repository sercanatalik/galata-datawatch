//! **The runner's report**: `algo-<name>.json` in the status folder
//! (design D13), rewritten whole on each change and at most every 5 s.
//!
//! It says whether the algo is enabled and running, when it last heard the
//! market, its last order's client id and answer, and its last failure. **It
//! holds no size, price or cash**: the status folder is read by the
//! deployment's health, and a report is no place for the book.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;

/// How often the report is written at most.
pub const EVERY: Duration = Duration::from_secs(5);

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

/// **The report.**
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Report {
    /// The algo.
    pub name: String,
    /// Its run, as its client ids carry it.
    pub run: String,
    /// Whether its record says enabled.
    pub enabled: bool,
    /// `disabled`, `starting` or `running`.
    pub phase: String,
    /// When it last received market data.
    pub last_market_micros: Option<i64>,
    /// Its last order.
    pub last_order: Option<LastOrder>,
    /// Its last failure.
    pub last_failure: Option<LastFailure>,
    /// When the report was written.
    pub written_at_micros: i64,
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
                phase: "disabled".into(),
                last_market_micros: None,
                last_order: None,
                last_failure: None,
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
    /// `now` is forced, as a failure is.
    pub fn flush(&mut self, now_micros: i64, force: bool) -> std::io::Result<()> {
        let due = self.written.is_none_or(|w| w.elapsed() >= EVERY);
        if !self.dirty || !(due || force) {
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
            r.last_market_micros = Some(5);
            r.last_order = Some(LastOrder {
                client_order_id: "a1-r7-3".into(),
                status: "accepted".into(),
            });
        });
        writer.flush(10, false).unwrap();
        let text = std::fs::read_to_string(dir.path().join("algo-a1.json")).unwrap();
        let written: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(written["last_order"]["client_order_id"], "a1-r7-3");
        assert_eq!(written["enabled"], true);
        // Every number in it is a time.
        fn numbers(v: &serde_json::Value, at: &str, out: &mut Vec<String>) {
            match v {
                serde_json::Value::Number(_) => out.push(at.into()),
                serde_json::Value::Object(m) => {
                    for (k, v) in m {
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
}
