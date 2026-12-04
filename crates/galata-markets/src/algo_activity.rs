//! **What each algo did, counted** (`add-controlroom-algos`, `algo-activity`).
//!
//! ```text
//!   an algo's order answered            -> one line: placed, or refused
//!   a runner's report, sampled          -> one line per counter that rose
//!        |
//!        v
//!   var/state/algo-activity.jsonl       appended, never rewritten
//!        |
//!        v
//!   GET /v1/algos/{name}/activity       each count for 24h, 7d, 30d and the epoch
//! ```
//!
//! **A runner's counters are cumulative since its run began**, so a line
//! keeps the count it reached as well as the increase: after a restart of
//! galata-markets the next sample continues from the last count kept for that
//! run, and a new run starts from zero. galata-markets knows no counter by
//! name. Fills are not kept here: they are counted from the strategy fold.
//!
//! **Counting begins when the file is first written.** A period reaching
//! back before that is stated unknown, with that time, never zero.
//!
//! A line holds a name, a count and a time: no size, price or cash amount.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// The file, in the state folder.
pub const FILE: &str = "algo-activity.jsonl";

/// How often each runner's report is sampled for its counters.
pub const SAMPLE_EVERY: Duration = Duration::from_secs(5);

/// What a line counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum What {
    /// An order of the algo's galata-markets accepted, a repeat never.
    Placed,
    /// An order or amendment of the algo's galata-markets refused.
    Refused,
    /// A counter the algo declares, by the name it gave.
    Counter,
}

/// One increase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    /// The algo.
    pub algo: String,
    /// What rose.
    pub what: What,
    /// A counter's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// By how much.
    pub by: u64,
    /// When, in micros.
    pub at_micros: i64,
    /// A counter's run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    /// The count a counter reached in that run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
}

/// One algo's logged counts over a period.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Counts {
    /// Orders placed.
    pub placed: u64,
    /// Orders and amendments refused.
    pub refused: u64,
    /// Each counter the algo ever reported, zero where it did not rise.
    pub counters: BTreeMap<String, u64>,
}

#[derive(Debug, Default)]
struct Inner {
    path: Option<PathBuf>,
    /// When counting began; `None` where nothing is counted.
    began: Option<i64>,
    lines: Vec<Line>,
    /// The count last kept for each algo's run and counter.
    reached: HashMap<(String, String, String), u64>,
}

/// The log. Cloned, it is the same log.
#[derive(Debug, Clone, Default)]
pub struct Activity {
    inner: Arc<Mutex<Inner>>,
}

impl Activity {
    /// **Open the log in the state folder**, reading what it holds; a new one
    /// begins counting at `now_micros`. A line that cannot be read, as one
    /// cut short by a stop, is skipped.
    pub fn open(dir: &Path, now_micros: i64) -> Result<Activity, String> {
        let path = dir.join(FILE);
        let mut inner = Inner {
            path: Some(path.clone()),
            ..Inner::default()
        };
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                for line in text.lines() {
                    if let Ok(began) = serde_json::from_str::<Began>(line) {
                        inner.began.get_or_insert(began.began_at_micros);
                    } else if let Ok(line) = serde_json::from_str::<Line>(line) {
                        inner.keep(line);
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{} could not be read: {e}", path.display())),
        }
        if inner.began.is_none() {
            inner.began = Some(now_micros);
            inner
                .append(&json!({ "began_at_micros": now_micros }))
                .map_err(|e| format!("{} could not be written: {e}", path.display()))?;
        }
        Ok(Activity {
            inner: Arc::new(Mutex::new(inner)),
        })
    }

    /// A log kept in memory alone, counting from `now_micros`: for a test.
    pub fn in_memory(now_micros: i64) -> Activity {
        Activity {
            inner: Arc::new(Mutex::new(Inner {
                began: Some(now_micros),
                ..Inner::default()
            })),
        }
    }

    fn with<T>(&self, f: impl FnOnce(&mut Inner) -> T) -> T {
        f(&mut self.inner.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// When counting began; `None` where nothing is counted.
    pub fn began(&self) -> Option<i64> {
        self.with(|i| i.began)
    }

    /// **Count one order of an algo's**: placed, or refused.
    pub fn order(&self, algo: &str, placed: bool, at_micros: i64) {
        self.with(|i| {
            i.record(Line {
                algo: algo.to_string(),
                what: if placed { What::Placed } else { What::Refused },
                name: None,
                by: 1,
                at_micros,
                run: None,
                count: None,
            })
        });
    }

    /// **Sample one runner's report**: a line for each counter that rose
    /// since the count last kept for its run, a run not seen before starting
    /// from zero. A report that states no run or no counters adds nothing.
    pub fn sample(&self, algo: &str, report: &Value, at_micros: i64) {
        let (Some(run), Some(counters)) = (report["run"].as_str(), report["counters"].as_object())
        else {
            return;
        };
        self.with(|i| {
            for (name, count) in counters {
                let Some(count) = count.as_u64() else {
                    continue;
                };
                let key = (algo.to_string(), run.to_string(), name.clone());
                let reached = i.reached.get(&key).copied().unwrap_or(0);
                if count > reached {
                    i.record(Line {
                        algo: algo.to_string(),
                        what: What::Counter,
                        name: Some(name.clone()),
                        by: count - reached,
                        at_micros,
                        run: Some(run.to_string()),
                        count: Some(count),
                    });
                }
            }
        });
    }

    /// **One algo's counts in `[from, to)`**, with every counter it ever
    /// reported, whether or not it still declares it.
    pub fn counts(&self, algo: &str, from: i64, to: i64) -> Counts {
        self.with(|i| {
            let mut counts = Counts::default();
            let names: BTreeSet<&String> = i
                .lines
                .iter()
                .filter(|l| l.algo == algo)
                .filter_map(|l| l.name.as_ref())
                .collect();
            for name in names {
                counts.counters.insert(name.clone(), 0);
            }
            for line in &i.lines {
                if line.algo != algo || line.at_micros < from || line.at_micros >= to {
                    continue;
                }
                match (line.what, &line.name) {
                    (What::Placed, _) => counts.placed += line.by,
                    (What::Refused, _) => counts.refused += line.by,
                    (What::Counter, Some(name)) => {
                        *counts.counters.entry(name.clone()).or_default() += line.by
                    }
                    (What::Counter, None) => {}
                }
            }
            counts
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Began {
    began_at_micros: i64,
}

impl Inner {
    fn keep(&mut self, line: Line) {
        if let (What::Counter, Some(name), Some(run), Some(count)) =
            (line.what, &line.name, &line.run, line.count)
        {
            self.reached
                .insert((line.algo.clone(), run.clone(), name.clone()), count);
        }
        self.lines.push(line);
    }

    fn append(&self, value: &impl Serialize) -> std::io::Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let mut text = serde_json::to_string(value).expect("a line serialises");
        text.push('\n');
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        file.write_all(text.as_bytes())
    }

    /// Append, then keep: a count is kept in memory though its line was not
    /// written, and the failure is logged.
    fn record(&mut self, line: Line) {
        if self.began.is_none() {
            return;
        }
        if let Err(error) = self.append(&line) {
            tracing::warn!(%error, "an algo's activity could not be written");
        }
        self.keep(line);
    }
}

/// **Sample every algo's report**, for as long as galata-markets runs: off
/// the request path, so counters are kept though nobody reads them.
pub async fn follow(markets: crate::Shared, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        sample_all(&markets);
    }
}

/// One pass of [`follow`].
pub fn sample_all(markets: &crate::Markets) {
    let now = crate::now_micros();
    for name in markets.algos.all().keys() {
        let files = markets.algo_status.files(&markets.health.status, name);
        if let Some(report) = &files.report {
            markets.algo_activity.sample(name, report, now);
        }
        // Its newest declared params, kept though nobody reads them
        // (`add-algo-params`).
        markets.algo_params.observe(name, files.report.as_ref());
    }
}

/// One period's counts as served: a logged count is `null`, with the time
/// counting began, where the period starts before it.
pub fn period(activity: &Activity, algo: &str, from: i64, to: i64, fills: usize) -> Value {
    let counts = activity.counts(algo, from, to);
    let began = activity.began();
    let known = began.is_some_and(|b| from >= b);
    let stated = |n: u64| if known { json!(n) } else { Value::Null };
    let counters: BTreeMap<&String, Value> = counts
        .counters
        .iter()
        .map(|(k, v)| (k, stated(*v)))
        .collect();
    let mut out = json!({
        "from_micros": from,
        "fills": fills,
        "orders_placed": stated(counts.placed),
        "orders_refused": stated(counts.refused),
        "counters": counters,
    });
    if !known {
        out["counted_from_micros"] = json!(began);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(run: &str, counters: Value) -> Value {
        json!({"name": "a1", "run": run, "counters": counters})
    }

    #[test]
    fn a_counter_keeps_counting_across_a_restart_of_its_runner() {
        let log = Activity::in_memory(0);
        log.sample("a1", &report("r1", json!({"stops": 2})), 10);
        log.sample("a1", &report("r1", json!({"stops": 3})), 20);
        log.sample("a1", &report("r1", json!({"stops": 3})), 30);
        // A new run, from zero.
        log.sample("a1", &report("r2", json!({"stops": 1})), 40);
        assert_eq!(log.counts("a1", 0, 100).counters["stops"], 4);
        assert_eq!(log.counts("a1", 15, 100).counters["stops"], 2);
        assert_eq!(log.counts("a2", 0, 100), Counts::default());
    }

    #[test]
    fn a_restart_of_galata_markets_between_samples_loses_and_doubles_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let log = Activity::open(dir.path(), 5).unwrap();
        log.sample("a1", &report("r1", json!({"stops": 2})), 10);
        log.order("a1", true, 11);
        drop(log);
        // The runner counted one more while galata-markets was away.
        let log = Activity::open(dir.path(), 99).unwrap();
        assert_eq!(log.began(), Some(5), "counting began once");
        log.sample("a1", &report("r1", json!({"stops": 3})), 20);
        log.sample("a1", &report("r1", json!({"stops": 3})), 21);
        let counts = log.counts("a1", 0, 100);
        assert_eq!(counts.counters["stops"], 3);
        assert_eq!(counts.placed, 1);
        // A line cut short by a stop is skipped.
        let path = dir.path().join(FILE);
        let mut text = std::fs::read_to_string(&path).unwrap();
        text.push_str("{\"algo\":\"a1\",\"what\":\"pla");
        std::fs::write(&path, text).unwrap();
        let log = Activity::open(dir.path(), 99).unwrap();
        assert_eq!(log.counts("a1", 0, 100).placed, 1);
    }

    #[test]
    fn a_counter_the_algo_no_longer_declares_is_still_given() {
        let log = Activity::in_memory(0);
        log.sample("a1", &report("r1", json!({"trims": 2, "stops": 1})), 10);
        log.sample("a1", &report("r2", json!({"stops": 1})), 50);
        assert_eq!(log.counts("a1", 0, 100).counters["trims"], 2);
        let later = log.counts("a1", 40, 100);
        assert_eq!(later.counters["trims"], 0, "named, though it did not rise");
        assert_eq!(later.counters["stops"], 1);
    }

    #[test]
    fn an_algo_that_declares_none_and_an_older_report_add_nothing() {
        let log = Activity::in_memory(0);
        log.sample("a1", &report("r1", json!({})), 10);
        log.sample("a1", &json!({"name": "a1", "run": "r1"}), 10);
        assert_eq!(log.counts("a1", 0, 100), Counts::default());
    }

    #[test]
    fn a_period_before_counting_began_is_unknown_with_that_time_and_never_zero() {
        let log = Activity::in_memory(1_000);
        log.order("a1", true, 1_500);
        log.order("a1", false, 1_600);
        log.sample("a1", &report("r1", json!({"stops": 1})), 1_700);
        let known = period(&log, "a1", 1_000, 2_000, 3);
        assert_eq!(known["orders_placed"], 1);
        assert_eq!(known["orders_refused"], 1);
        assert_eq!(known["counters"]["stops"], 1);
        assert_eq!(known["fills"], 3);
        assert!(known.get("counted_from_micros").is_none());
        let before = period(&log, "a1", 500, 2_000, 3);
        assert!(before["orders_placed"].is_null());
        assert!(before["orders_refused"].is_null());
        assert!(before["counters"]["stops"].is_null());
        assert_eq!(before["counted_from_micros"], 1_000);
        assert_eq!(before["fills"], 3, "fills are counted from the fold");
    }

    #[test]
    fn a_log_that_was_never_opened_counts_nothing_and_states_everything_unknown() {
        let log = Activity::default();
        log.order("a1", true, 10);
        assert_eq!(log.counts("a1", 0, 100).placed, 0);
        assert!(period(&log, "a1", 0, 100, 0)["orders_placed"].is_null());
    }
}
