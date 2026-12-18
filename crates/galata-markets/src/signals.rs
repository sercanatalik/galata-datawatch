//! **The newest signals, from memory** (`add-algo-runner`, `signal-access`,
//! design D9).
//!
//! ```text
//!   GET /v1/signals/latest?signal=&horizon=[&measure=][&ticker=][&h=]
//! ```
//!
//! The tape's signals (`kind=signals/date=*/t-<computed>_…`) are folded into a
//! cache of the newest row per signal, horizon, measure, instrument or pair,
//! and step ahead `h`: the greatest `asof`, then the greatest `computed`. A
//! forecast over several steps (h = 1..72, say) answers one row
//! per step; `h=` asks for one. Each row carries its `params`, parsed. A
//! signal that stops writing some `h` leaves its last rows answerable until
//! they leave the lookback (`add-jump-risk-signal`, design D8). The cache reads
//! the whole lookback once, then on each refresh only the segments computed
//! after the newest it has folded, which their names say without opening
//! them. **A request never touches disk**, so polling costs the same for one
//! algo or ten.
//!
//! **Any client with a token** reads it: a signal is a figure computed from
//! market data, not the book.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use galata_segments::Cursor;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::Shared;

const DAY_MICROS: i64 = 86_400_000_000;

/// One signal row, as it is answered.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Row {
    /// What the number is.
    pub signal: String,
    /// Its horizon.
    pub horizon: String,
    /// Its measure.
    pub measure: String,
    /// The instrument, or the first of a pair.
    pub ticker_i: String,
    /// The second of a pair.
    pub ticker_j: Option<String>,
    /// Bars ahead.
    pub h: i64,
    /// The number, or `None` with `absent` saying why.
    pub value: Option<f64>,
    /// Why there is no number.
    pub absent: Option<String>,
    /// The effective sample it rests on.
    pub n_eff: Option<f64>,
    /// The close it stands on.
    pub asof_micros: i64,
    /// The bar a forecast is for.
    pub target_micros: i64,
    /// When it became known.
    pub computed_micros: i64,
    /// How it was computed.
    pub model: String,
    /// The first figure after a dropped bar.
    pub after_gap: bool,
    /// The run that computed it.
    pub run_id: String,
    /// What drove it, as the calculator wrote it: parsed JSON, or the text
    /// itself where it does not parse.
    pub params: serde_json::Value,
}

/// `(measure, ticker_i, ticker_j, h)`.
type Key = (String, String, Option<String>, i64);

#[derive(Debug, Default)]
struct Held {
    /// `(signal, horizon)` → `(measure, ticker_i, ticker_j, h)` → the newest row.
    latest: BTreeMap<(String, String), BTreeMap<Key, Row>>,
    /// The newest computed time folded, from the segments' names.
    folded_through: Option<i64>,
    /// How many segment files have been read, for the tests that a poll
    /// reads none.
    files_read: u64,
}

/// **The cache**, shared by the route and its refresher.
#[derive(Debug, Clone, Default)]
pub struct Signals(Arc<Mutex<Held>>);

impl Signals {
    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// How many segment files the cache has read in all.
    pub fn files_read(&self) -> u64 {
        self.held().files_read
    }

    /// **Fold what is new on the tape**: every segment in the lookback whose
    /// computed time is after the newest folded. Blocking: run it off the
    /// request path. How many segments it read.
    pub fn refresh(&self, tape: &Path, lookback_days: u32, now_micros: i64) -> usize {
        let root = tape.join(format!("kind={}", galata_wire::Kind::Signals));
        let oldest =
            galata_datawatch::calendar::date_of(now_micros - i64::from(lookback_days) * DAY_MICROS);
        let through = self.held().folded_through;
        let mut fresh: Vec<(i64, PathBuf)> = Vec::new();
        for entry in std::fs::read_dir(&root).into_iter().flatten().flatten() {
            let Some(date) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.strip_prefix("date="))
                .map(str::to_string)
            else {
                continue;
            };
            if date < oldest {
                continue;
            }
            for (cursor, path) in galata_segments::list_segments(&entry.path()) {
                let Cursor::Time { last_micros, .. } = cursor else {
                    continue;
                };
                if through.is_none_or(|t| last_micros > t) {
                    fresh.push((last_micros, path));
                }
            }
        }
        fresh.sort();
        let mut read = 0;
        for (computed, path) in &fresh {
            // A segment that will not read is the layout check's to report.
            let Ok(batches) = galata_segments::read_segment(path) else {
                continue;
            };
            let rows: Vec<Row> = batches.iter().flat_map(rows_of).collect();
            let mut held = self.held();
            held.files_read += 1;
            for row in rows {
                let by = held
                    .latest
                    .entry((row.signal.clone(), row.horizon.clone()))
                    .or_default();
                let key = (
                    row.measure.clone(),
                    row.ticker_i.clone(),
                    row.ticker_j.clone(),
                    row.h,
                );
                let newer = by.get(&key).is_none_or(|kept| {
                    (row.asof_micros, row.computed_micros)
                        > (kept.asof_micros, kept.computed_micros)
                });
                if newer {
                    by.insert(key, row);
                }
            }
            held.folded_through = Some(held.folded_through.map_or(*computed, |t| t.max(*computed)));
            read += 1;
        }
        read
    }

    /// The newest rows of one signal and horizon, optionally of one measure,
    /// one instrument or one step ahead; `None` where it has none.
    pub fn latest(
        &self,
        signal: &str,
        horizon: &str,
        measure: Option<&str>,
        ticker: Option<&str>,
        h: Option<i64>,
    ) -> Option<Vec<Row>> {
        let held = self.held();
        let by = held
            .latest
            .get(&(signal.to_string(), horizon.to_string()))?;
        Some(
            by.values()
                .filter(|r| measure.is_none_or(|m| r.measure == m))
                .filter(|r| h.is_none_or(|h| r.h == h))
                .filter(|r| {
                    ticker.is_none_or(|t| r.ticker_i == t || r.ticker_j.as_deref() == Some(t))
                })
                .cloned()
                .collect(),
        )
    }
}

fn rows_of(batch: &RecordBatch) -> Vec<Row> {
    let text = |name: &str| {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>().cloned())
    };
    let int = |name: &str| {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
    };
    let float = |name: &str| {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>().cloned())
    };
    let boolean = |name: &str| {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<BooleanArray>().cloned())
    };
    let (
        Some(signal),
        Some(horizon),
        Some(measure),
        Some(ticker_i),
        Some(ticker_j),
        Some(h),
        Some(value),
        Some(absent),
        Some(n_eff),
        Some(asof),
        Some(target),
        Some(computed),
        Some(model),
        Some(after_gap),
        Some(run_id),
        Some(params),
    ) = (
        text("signal"),
        text("horizon"),
        text("measure"),
        text("ticker_i"),
        text("ticker_j"),
        int("h"),
        float("value"),
        text("absent"),
        float("n_eff"),
        int("asof_micros"),
        int("target_micros"),
        int("computed_micros"),
        text("model"),
        boolean("after_gap"),
        text("run_id"),
        text("params"),
    )
    else {
        return Vec::new();
    };
    let opt_text = |a: &StringArray, i: usize| (!a.is_null(i)).then(|| a.value(i).to_string());
    let opt_float = |a: &Float64Array, i: usize| (!a.is_null(i)).then(|| a.value(i));
    (0..batch.num_rows())
        .map(|i| Row {
            signal: signal.value(i).to_string(),
            horizon: horizon.value(i).to_string(),
            measure: measure.value(i).to_string(),
            ticker_i: ticker_i.value(i).to_string(),
            ticker_j: opt_text(&ticker_j, i),
            h: h.value(i),
            value: opt_float(&value, i),
            absent: opt_text(&absent, i),
            n_eff: opt_float(&n_eff, i),
            asof_micros: asof.value(i),
            target_micros: target.value(i),
            computed_micros: computed.value(i),
            model: model.value(i).to_string(),
            after_gap: after_gap.value(i),
            run_id: run_id.value(i).to_string(),
            params: parsed(&params, i),
        })
        .collect()
}

/// A row's `params` as JSON: null where it is null, the text where it does not parse.
fn parsed(params: &StringArray, i: usize) -> serde_json::Value {
    if params.is_null(i) {
        return serde_json::Value::Null;
    }
    let text = params.value(i);
    serde_json::from_str(text).unwrap_or_else(|_| serde_json::Value::String(text.to_string()))
}

/// **Refresh the cache for good**: the whole lookback at once, then every
/// `every`, each read off the request path.
pub async fn follow(signals: Signals, tape: PathBuf, lookback_days: u32, every: Duration) {
    loop {
        let (s, t) = (signals.clone(), tape.clone());
        let _ =
            tokio::task::spawn_blocking(move || s.refresh(&t, lookback_days, crate::now_micros()))
                .await;
        tokio::time::sleep(every).await;
    }
}

/// What `/v1/signals/latest` is asked.
#[derive(Debug, Deserialize)]
pub struct Ask {
    /// The signal: `varcov`, `carry`.
    pub signal: String,
    /// Its horizon: `1d`, `30m`.
    pub horizon: String,
    /// One measure only.
    pub measure: Option<String>,
    /// One instrument only, alone or in a pair.
    pub ticker: Option<String>,
    /// One step ahead only: `1` for the next hour of a 1h forecast.
    pub h: Option<i64>,
}

/// `GET /v1/signals/latest`, from the cache alone.
pub async fn latest_route(State(markets): State<Shared>, Query(ask): Query<Ask>) -> Response {
    // Conviction is set by hand and kept on the bus, not computed: read from
    // its bucket, every current one, an empty list meaning none is held
    // (`conviction-signal`).
    if ask.signal == crate::conviction::SIGNAL {
        if ask.horizon != crate::conviction::HORIZON {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error": format!(
                    "conviction is read with the horizon {}, not {}",
                    crate::conviction::HORIZON, ask.horizon
                )})),
            )
                .into_response();
        }
        return match crate::conviction::current(&markets, crate::now_micros()).await {
            Ok(held) => Json(json!({
                "signal": ask.signal,
                "horizon": ask.horizon,
                "rows": crate::conviction::signal_rows(&held, ask.ticker.as_deref()),
            }))
            .into_response(),
            Err(refused) => refused,
        };
    }
    match markets.signals.latest(
        &ask.signal,
        &ask.horizon,
        ask.measure.as_deref(),
        ask.ticker.as_deref(),
        ask.h,
    ) {
        Some(rows) => Json(json!({
            "signal": ask.signal,
            "horizon": ask.horizon,
            "rows": rows,
        }))
        .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": format!(
                    "no {} {} signal has been computed within the lookback",
                    ask.signal, ask.horizon
                )
            })),
        )
            .into_response(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow::array::ArrayRef;

    /// One row of the signals schema, as `py/signals` writes it.
    pub(crate) struct Given<'a> {
        pub signal: &'a str,
        pub horizon: &'a str,
        pub measure: &'a str,
        pub ticker_i: &'a str,
        pub ticker_j: Option<&'a str>,
        pub value: Option<f64>,
        pub absent: Option<&'a str>,
        pub asof: i64,
    }

    /// Commit one run's rows to the tape, as `galata-signals-commit` does.
    pub(crate) fn commit(tape: &Path, computed: i64, run: &str, given: &[Given]) {
        let ones = vec![1; given.len()];
        commit_with(tape, computed, run, given, &ones, &|_| "{}".into());
    }

    /// `commit` with each row's `h` and `params` stated.
    pub(crate) fn commit_with(
        tape: &Path,
        computed: i64,
        run: &str,
        given: &[Given],
        hs: &[i64],
        params: &dyn Fn(usize) -> String,
    ) {
        let n = given.len();
        let s = |f: &dyn Fn(&Given) -> String| -> ArrayRef {
            Arc::new(StringArray::from(given.iter().map(f).collect::<Vec<_>>()))
        };
        let columns: Vec<ArrayRef> = vec![
            s(&|g| g.signal.into()),
            s(&|g| g.horizon.into()),
            s(&|g| g.measure.into()),
            s(&|g| g.ticker_i.into()),
            Arc::new(StringArray::from(
                given.iter().map(|g| g.ticker_j).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(hs.to_vec())),
            Arc::new(Float64Array::from(
                given.iter().map(|g| g.value).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                given.iter().map(|g| g.absent).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(vec![Some(100.0); n])),
            Arc::new(Int64Array::from(
                given.iter().map(|g| g.asof).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                given
                    .iter()
                    .zip(hs)
                    .map(|(g, h)| g.asof + h * DAY_MICROS)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(vec![computed; n])),
            Arc::new(Int64Array::from(vec![None::<i64>; n])),
            Arc::new(Int64Array::from(vec![None::<i64>; n])),
            s(&|_| "ewma".into()),
            Arc::new(StringArray::from((0..n).map(params).collect::<Vec<_>>())),
            Arc::new(BooleanArray::from(vec![true; n])),
            Arc::new(BooleanArray::from(vec![false; n])),
            s(&|_| "test".into()),
            s(&|_| run.into()),
        ];
        let batch = RecordBatch::try_new(galata_datawatch::signals::schema(), columns).unwrap();
        galata_datawatch::signals::write(tape, computed, run, "test", &batch).unwrap();
    }

    const NOW: i64 = 1_795_900_000_000_000;
    const H: i64 = 3_600_000_000;

    fn varcov(asof: i64, value: Option<f64>, absent: Option<&'static str>) -> Given<'static> {
        Given {
            signal: "varcov",
            horizon: "1d",
            measure: "correlation",
            ticker_i: "BTC",
            ticker_j: Some("ETH"),
            value,
            absent,
            asof,
        }
    }

    #[test]
    fn the_newest_row_wins_by_asof_then_by_computed() {
        let tape = tempfile::tempdir().unwrap();
        let signals = Signals::default();
        commit(
            tape.path(),
            NOW - 3 * H,
            "r1",
            &[varcov(NOW - 2 * DAY_MICROS, Some(0.5), None)],
        );
        commit(
            tape.path(),
            NOW - 2 * H,
            "r2",
            &[varcov(NOW - DAY_MICROS, Some(0.6), None)],
        );
        // A recomputation of the same close an hour later.
        commit(
            tape.path(),
            NOW - H,
            "r3",
            &[varcov(NOW - DAY_MICROS, Some(0.7), None)],
        );
        signals.refresh(tape.path(), 7, NOW);
        let rows = signals.latest("varcov", "1d", None, None, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, Some(0.7), "the later computation");
        assert_eq!(rows[0].run_id, "r3");
        assert_eq!(rows[0].asof_micros, NOW - DAY_MICROS);
    }

    #[test]
    fn a_poll_with_nothing_new_reads_no_file_and_a_new_run_is_read_alone() {
        let tape = tempfile::tempdir().unwrap();
        let signals = Signals::default();
        commit(
            tape.path(),
            NOW - 2 * H,
            "r1",
            &[varcov(NOW - DAY_MICROS, Some(0.5), None)],
        );
        assert_eq!(signals.refresh(tape.path(), 7, NOW), 1);
        assert_eq!(signals.files_read(), 1);
        for _ in 0..10 {
            assert!(signals.latest("varcov", "1d", None, None, None).is_some());
        }
        assert_eq!(signals.refresh(tape.path(), 7, NOW), 0, "nothing new");
        assert_eq!(
            signals.files_read(),
            1,
            "ten answers and a refresh, no file read"
        );
        commit(tape.path(), NOW - H, "r2", &[varcov(NOW, Some(0.9), None)]);
        assert_eq!(signals.refresh(tape.path(), 7, NOW), 1, "the new run alone");
        assert_eq!(
            signals.latest("varcov", "1d", None, None, None).unwrap()[0].value,
            Some(0.9)
        );
    }

    #[test]
    fn an_absent_figure_says_why_and_rows_filter_by_measure_and_ticker() {
        let tape = tempfile::tempdir().unwrap();
        let signals = Signals::default();
        commit(
            tape.path(),
            NOW - H,
            "r1",
            &[
                Given {
                    signal: "realvol",
                    horizon: "1d",
                    measure: "forecast",
                    ticker_i: "SOL",
                    ticker_j: None,
                    value: None,
                    absent: Some("too_few_bars"),
                    asof: NOW - DAY_MICROS,
                },
                Given {
                    signal: "realvol",
                    horizon: "1d",
                    measure: "forecast",
                    ticker_i: "BTC",
                    ticker_j: None,
                    value: Some(0.4),
                    absent: None,
                    asof: NOW - DAY_MICROS,
                },
            ],
        );
        signals.refresh(tape.path(), 7, NOW);
        let sol = signals
            .latest("realvol", "1d", None, Some("SOL"), None)
            .unwrap();
        assert_eq!(sol.len(), 1);
        assert_eq!(sol[0].value, None);
        assert_eq!(sol[0].absent.as_deref(), Some("too_few_bars"));
        assert_eq!(
            signals
                .latest("realvol", "1d", Some("forecast"), None, None)
                .unwrap()
                .len(),
            2
        );
        assert!(
            signals
                .latest("realvol", "1d", Some("other"), None, None)
                .unwrap()
                .is_empty()
        );
        assert!(signals.latest("nosuch", "1d", None, None, None).is_none());
    }

    #[test]
    fn nothing_older_than_the_lookback_is_read() {
        let tape = tempfile::tempdir().unwrap();
        let signals = Signals::default();
        commit(
            tape.path(),
            NOW - 20 * DAY_MICROS,
            "old",
            &[varcov(NOW - 20 * DAY_MICROS, Some(0.1), None)],
        );
        signals.refresh(tape.path(), 7, NOW);
        assert!(signals.latest("varcov", "1d", None, None, None).is_none());
        assert_eq!(signals.files_read(), 0);
    }

    fn jump(ticker: &'static str, measure: &'static str, asof: i64, value: f64) -> Given<'static> {
        Given {
            signal: "jump_risk",
            horizon: "1h",
            measure,
            ticker_i: ticker,
            ticker_j: None,
            value: Some(value),
            absent: None,
            asof,
        }
    }

    #[test]
    fn a_forecast_over_several_hours_answers_one_row_per_h_with_its_params() {
        let tape = tempfile::tempdir().unwrap();
        let signals = Signals::default();
        let rows = [
            jump("BTC", "p_jump_clock", NOW - H, 0.05),
            jump("BTC", "p_jump_clock", NOW - H, 0.07),
            jump("BTC", "p_jump_clock", NOW - H, 0.11),
        ];
        commit_with(tape.path(), NOW - H / 2, "r1", &rows, &[1, 2, 3], &|i| {
            if i == 2 {
                r#"{"events":["ny_0830"],"model":"K"}"#.into()
            } else {
                "not json".into()
            }
        });
        signals.refresh(tape.path(), 7, NOW);
        let all = signals
            .latest("jump_risk", "1h", Some("p_jump_clock"), None, None)
            .unwrap();
        assert_eq!(
            all.iter().map(|r| r.h).collect::<Vec<_>>(),
            vec![1, 2, 3],
            "one row per h"
        );
        assert_eq!(all[2].params["events"][0], "ny_0830");
        assert_eq!(
            all[0].params,
            serde_json::Value::String("not json".into()),
            "kept as text"
        );
        let next = signals
            .latest("jump_risk", "1h", None, None, Some(1))
            .unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].value, Some(0.05));
    }

    #[test]
    fn a_recomputed_row_at_the_same_h_answers_the_later() {
        let tape = tempfile::tempdir().unwrap();
        let signals = Signals::default();
        let asof = NOW - H;
        commit_with(
            tape.path(),
            NOW - 40 * 60_000_000,
            "r1",
            &[
                jump("BTC", "p_jump", asof, 0.05),
                jump("BTC", "p_jump", asof, 0.06),
            ],
            &[1, 2],
            &|_| "{}".into(),
        );
        commit_with(
            tape.path(),
            NOW - 10 * 60_000_000,
            "r2",
            &[jump("BTC", "p_jump", asof, 0.08)],
            &[2],
            &|_| "{}".into(),
        );
        signals.refresh(tape.path(), 7, NOW);
        let rows = signals.latest("jump_risk", "1h", None, None, None).unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| (r.h, r.value, r.run_id.as_str()))
                .collect::<Vec<_>>(),
            vec![(1, Some(0.05), "r1"), (2, Some(0.08), "r2")]
        );
    }
}
