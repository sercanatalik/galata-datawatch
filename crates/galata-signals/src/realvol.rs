//! `realvol`: each instrument's volatility tomorrow and over the next week,
//! from its realized variance (Tier 16).
//!
//! HARQ (Bollerslev, Patton and Quaedvlieg 2016; `galata_quant::har`): the
//! next day's realized variance regressed on the last day's, the last 7 days'
//! and the last 30 days' means, the day's weight shrunk when its realized
//! quarticity says it was noisily measured. Each UTC day's RV is Σr² over its
//! 24 hourly log returns (`galata_quant::realized`), whole days only.
//! galata-research's registered study (item 24, `har_long.py`, Binance BTC
//! and ETH 2020–2026) found HARQ beat GARCH at 1d on both, significantly
//! (uSPA p 0.016, 0.000), and the record's coarser RV forecast better than
//! 5-minute RV. Once a day has closed:
//!
//! - `sigma_1d`, √ of the forecast variance of the day now opening;
//! - `sigma_7d`, √ of the forecast sum over the next 7 days (a direct
//!   regression per horizon, not an iterated one);
//! - `rv_sigma_1d`, √RV of the day just closed, what the forecast is judged
//!   by;
//! - `vol_term`, that day's RV over the mean of the last 30: above 1,
//!   volatility is high against its month;
//! - `qlike_harq`, `qlike_naive` and `qlike_mean30`: over the last 60 days,
//!   the loss of HARQ's walk-forward forecast (refitted each day on the days
//!   before) against yesterday's RV and the 30-day mean. QLIKE is robust to
//!   the noise in RV as a proxy (Patton 2011). On the record to 29 September,
//!   HARQ's was 0.46–0.81 against 0.70–2.50 for yesterday's RV and 0.52–0.82
//!   for the 30-day mean, which beat it on CL alone (0.54 against 0.58);
//!   HAR's was within 0.04 of HARQ's. The model is stored beside its own
//!   evidence.
//!
//! An xyz perp's day holds all 24 hours, its closed session's included: the
//! position is held through them. A forecast outside its training targets'
//! range is replaced by their mean, and its params say `"filtered": true`.
//!
//! **A named day reads nothing after it** (`port-realvol-to-rust`, D5).
//! [`rows`] is the whole of a day's computation: the bars, the day's end and
//! the run in, the rows out. It drops every bar closing after the day's end
//! before anything else, so the rows of a past day are the same whatever the
//! tape has gathered since, and a caller can drive it over many days from one
//! read.

use std::collections::BTreeMap;
use std::path::Path;

use galata_quant::har::{self, Model};
use galata_quant::realized;

use crate::bars::{self, Bar};
use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::rows::Row;

/// The signal's name.
pub const SIGNAL: &str = "realvol";
/// Its one horizon.
pub const HORIZON: &str = "1d";
const DAY: i64 = 86_400_000_000;
const HOUR: i64 = 3_600_000_000;
const HOURS: usize = 24;
const MODEL: Model = Model::Harq;
/// Training days at the first refit; the library's 250 assumes years of
/// history.
const MIN_TRAIN: usize = 100;
const EVAL_DAYS: usize = 60;
const WEEK: usize = 7;
const MONTH: usize = 30;
const LAGS: [usize; 3] = [1, WEEK, MONTH];
const MEASURES: [&str; 7] = [
    "sigma_1d",
    "sigma_7d",
    "rv_sigma_1d",
    "vol_term",
    "qlike_harq",
    "qlike_naive",
    "qlike_mean30",
];

/// The day that closed, if no forecast for it is stored yet.
pub fn compute(tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole period on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, DAY, &["candles"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "realvol: nothing new since {}",
            calc::day(stored.unwrap_or_default())
        )));
    };
    let hourly = bars::candles(tape, "1h", HOUR)?;
    let (rows, instruments) = rows(&hourly, asof, run);
    Ok(Outcome {
        rows,
        said: vec![format!(
            "realvol: {instruments} instruments for the day to {}",
            calc::day(asof)
        )],
    })
}

/// One UTC day of an instrument: when it opened, and its realized variance
/// and quarticity when it holds all 24 hourly returns.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Day {
    /// The day's open.
    pub ts: i64,
    /// (RV, RQ) of a whole day.
    pub whole: Option<(f64, f64)>,
}

/// Each day an instrument has an hourly bar opening in, in order. A return
/// belongs to the day its bar opens in, and a bar after a hole has none.
pub fn days(hourly: &[Bar]) -> Vec<Day> {
    let mut returns: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for (i, bar) in hourly.iter().enumerate() {
        let day = returns.entry(bar.ts.div_euclid(DAY) * DAY).or_default();
        if i > 0 && hourly[i - 1].close_ts == bar.ts {
            day.push((bar.close / hourly[i - 1].close).ln());
        }
    }
    returns
        .into_iter()
        .map(|(ts, r)| Day {
            ts,
            whole: realized::bucket(&r, HOURS).measures.map(|m| (m.rv, m.rq)),
        })
        .collect()
}

/// Every instrument's seven measures for the day to `asof`, and how many
/// instruments there were: the whole of a day's computation.
///
/// Reads no bar closing after `asof`, whatever `hourly` holds.
pub fn rows(hourly: &BTreeMap<String, Vec<Bar>>, asof: i64, run: &Run) -> (Vec<Row>, usize) {
    rows_reading(hourly, asof, run, true)
}

/// [`rows`], with the guard a test can take out to prove it is what keeps a
/// later bar from a named day.
fn rows_reading(
    hourly: &BTreeMap<String, Vec<Bar>>,
    asof: i64,
    run: &Run,
    guarded: bool,
) -> (Vec<Row>, usize) {
    let mut out = Vec::new();
    let mut instruments = 0;
    for (ticker, all) in hourly {
        let kept: Vec<Bar> = all
            .iter()
            .filter(|bar| !guarded || bar.close_ts <= asof)
            .copied()
            .collect();
        let days: Vec<Day> = days(&kept)
            .into_iter()
            .filter(|day| !guarded || day.ts + DAY <= asof)
            .collect();
        if days.is_empty() {
            continue;
        }
        instruments += 1;
        out.extend(instrument(ticker, asof, &days, run));
    }
    (out, instruments)
}

/// How well the regressions fitted for the day to `asof` are determined.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Conditioning {
    /// The designs fitted: one per instrument, origin and horizon.
    pub designs: usize,
    /// The largest condition number of a design as it is.
    pub raw: f64,
    /// The largest with each column scaled to unit length, which is what two
    /// least-squares solvers' agreement on a forecast is bounded by.
    pub scaled: f64,
}

/// The conditioning of every design [`rows`] fits for the day to `asof`: the
/// measurement the comparison's fitted tolerance is fixed from
/// (`port-realvol-to-rust`, D2).
pub fn conditioning(hourly: &BTreeMap<String, Vec<Bar>>, asof: i64) -> Conditioning {
    let mut out = Conditioning {
        designs: 0,
        raw: 0.0,
        scaled: 0.0,
    };
    for all in hourly.values() {
        let kept: Vec<Bar> = all.iter().filter(|b| b.close_ts <= asof).copied().collect();
        let days = days(&kept);
        let today = days.iter().find(|day| day.ts + DAY == asof);
        if today.is_none_or(|day| day.whole.is_none()) {
            continue;
        }
        let whole: Vec<(f64, f64)> = days.iter().filter_map(|day| day.whole).collect();
        let n = whole.len();
        if n < MIN_TRAIN + MONTH + EVAL_DAYS {
            continue;
        }
        let rv: Vec<f64> = whole.iter().map(|d| d.0).collect();
        let rq: Vec<f64> = whole.iter().map(|d| d.1).collect();
        for origin in n - EVAL_DAYS - 1..n {
            for h in [1, WEEK] {
                if let Ok(x) = har::training_design(MODEL, &rv, &rq, origin, h, LAGS) {
                    out.designs += 1;
                    out.raw = out.raw.max(galata_quant::matrix::condition(&x));
                    out.scaled = out.scaled.max(galata_quant::matrix::condition_scaled(&x));
                }
            }
        }
    }
    out
}

fn params(filtered: bool) -> J {
    let mut entries = vec![
        ("model", J::text(MODEL.name())),
        ("rv", J::text("1h log returns, whole UTC days")),
        (
            "lags",
            J::List(LAGS.iter().map(|l| J::Int(*l as i64)).collect()),
        ),
        ("min_train", J::Int(MIN_TRAIN as i64)),
        ("eval_days", J::Int(EVAL_DAYS as i64)),
    ];
    if filtered {
        entries.push(("filtered", J::Bool(true)));
    }
    J::Map(entries)
}

/// One instrument's seven measures for the day to `asof`, from its days.
fn instrument(ticker: &str, asof: i64, days: &[Day], run: &Run) -> Vec<Row> {
    let mut sheet = Sheet::new(run, HORIZON, ticker, asof, "harq/1d", &params(false));
    // What a computed row of this signal carries beyond a sheet's: the day
    // it forecasts, and what fitted it.
    let dress = |rows: &mut [Row], from: usize, fit_from: Option<i64>| {
        for row in &mut rows[from..] {
            row.target_micros = asof + DAY;
            row.fitted = true;
            row.fitted_through_micros = Some(asof);
            row.fit_from_micros = fit_from;
        }
    };
    let absent_all = |mut sheet: Sheet, why: &str| -> Vec<Row> {
        sheet.absent(&MEASURES, why, None);
        for row in &mut sheet.rows {
            row.target_micros = asof + DAY;
        }
        sheet.rows
    };

    let today = days
        .iter()
        .find(|day| day.ts + DAY == asof)
        .and_then(|day| day.whole);
    let Some((today, _)) = today else {
        return absent_all(sheet, "the day to the asof is not whole on the tape");
    };
    let whole: Vec<(i64, f64, f64)> = days
        .iter()
        .filter_map(|day| day.whole.map(|(rv, rq)| (day.ts, rv, rq)))
        .collect();
    let n = whole.len();
    let need = MIN_TRAIN + MONTH + EVAL_DAYS;
    if n < need {
        let why = format!(
            "{n} whole days, under {need}: {MIN_TRAIN} to train, {MONTH} for the monthly mean, {EVAL_DAYS} to judge"
        );
        return absent_all(sheet, &why);
    }
    let rv: Vec<f64> = whole.iter().map(|d| d.1).collect();
    let rq: Vec<f64> = whole.iter().map(|d| d.2).collect();

    sheet.put("rv_sigma_1d", Some(today.sqrt()), None, Some(HOURS as f64));
    sheet.put(
        "vol_term",
        Some(today / calc::mean(&rv[n - MONTH..])),
        None,
        Some(MONTH as f64),
    );
    dress(&mut sheet.rows, 0, None);

    // From the origin 60 days before the last: each earlier origin's
    // day-ahead forecast is judged against the day that followed it.
    let first = n - EVAL_DAYS - 1;
    let forecasts = match har::walk(MODEL, &rv, &rq, first, &[1, WEEK], LAGS, MIN_TRAIN) {
        Ok(f) => f,
        Err(why) => {
            // The Python calculator fails its run here; a refusal of one
            // instrument's fit is written as that instrument's reason.
            let at = sheet.rows.len();
            sheet.absent(&MEASURES[..2], &why.reason, None);
            sheet.absent(&MEASURES[4..], &why.reason, None);
            for row in &mut sheet.rows[at..] {
                row.target_micros = asof + DAY;
            }
            return sheet.rows;
        }
    };
    let at = |origin: usize, h: usize| {
        forecasts
            .iter()
            .find(|f| f.origin == origin && f.h == h)
            .copied()
    };
    // The first usable day's open: every refit's window starts there.
    let fit_from = Some(whole[MONTH - 1].0);
    let (one, week) = (at(n - 1, 1), at(n - 1, WEEK));
    let from = sheet.rows.len();
    sheet.params(&params(one.is_some_and(|f| f.filtered)));
    sheet.put(
        "sigma_1d",
        one.map(|f| f.variance.sqrt()),
        None,
        Some(n as f64),
    );
    sheet.put(
        "sigma_7d",
        week.map(|f| f.cum_variance.sqrt()),
        None,
        Some(n as f64),
    );
    dress(&mut sheet.rows, from, fit_from);
    sheet.params(&params(false));

    // An origin is judged when the day after it is whole on the tape.
    let monthly = har::trailing_mean(&rv, MONTH);
    let (mut harq, mut naive, mut mean30, mut realized) = (vec![], vec![], vec![], vec![]);
    for origin in first..n - 1 {
        let Some(f) = at(origin, 1) else { continue };
        if whole[origin + 1].0 != whole[origin].0 + DAY {
            continue;
        }
        harq.push(f.variance);
        naive.push(rv[origin]);
        mean30.push(monthly[origin]);
        realized.push(rv[origin + 1]);
    }
    let judged = Some(realized.len() as f64);
    let from = sheet.rows.len();
    for (measure, forecast) in [
        ("qlike_harq", &harq),
        ("qlike_naive", &naive),
        ("qlike_mean30", &mean30),
    ] {
        sheet.put(
            measure,
            har::qlike(forecast, &realized),
            Some("no earlier forecast has its day closed"),
            judged,
        );
    }
    dress(&mut sheet.rows, from, None);
    sheet.rows
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-10 00:00 UTC.
    const ASOF: i64 = 1_796_860_800_000_000;

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + 16 * 60_000_000,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// Hourly bars for the `days` days to `to`, their returns from a fixed
    /// recurrence whose size wanders from day to day.
    fn hourly(days: i64, to: i64) -> Vec<Bar> {
        let mut state: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as f64 / (1u64 << 53) as f64
        };
        let mut out = Vec::new();
        let (mut close, mut scale) = (100.0f64, 0.004);
        let from = to - days * DAY;
        // One bar before the first day, so that day's first return exists.
        for k in -1..days * 24 {
            if k.rem_euclid(24) == 0 {
                scale = 0.7 * scale + 0.3 * 0.004 * (0.3 + 1.4 * next());
            }
            close *= (scale * (2.0 * next() - 1.0)).exp();
            let ts = from + k * HOUR;
            out.push(Bar {
                ts,
                close_ts: ts + HOUR,
                close,
            });
        }
        out
    }

    fn one(ticker: &str, bars: Vec<Bar>) -> BTreeMap<String, Vec<Bar>> {
        BTreeMap::from([(ticker.to_string(), bars)])
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    #[test]
    fn a_day_holds_its_24_returns_or_has_no_variance() {
        let bars = hourly(3, ASOF);
        let d = days(&bars);
        // The bar before the first day opens in the day before it.
        assert_eq!(d.len(), 4);
        assert_eq!(d[0].whole, None);
        assert!(d[1..].iter().all(|day| day.whole.is_some()));
        let rv: f64 = bars[49..73]
            .iter()
            .zip(&bars[48..72])
            .map(|(b, a)| (b.close / a.close).ln().powi(2))
            .sum();
        assert!((d[3].whole.unwrap().0 - rv).abs() < 1e-18);
        // An hour missing: the day has 22 returns, the bar after the hole none.
        let mut holed = bars.clone();
        holed.remove(60);
        let d = days(&holed);
        assert_eq!(d[3].whole, None);
        assert!(d[2].whole.is_some());
    }

    #[test]
    fn a_day_closes() {
        // 400 whole days to 2026-12-10 00:00: seven measures as of that
        // instant, targeting the day after.
        let (rows, instruments) = rows(&one("BTC", hourly(400, ASOF)), ASOF, &run());
        assert_eq!(instruments, 1);
        assert_eq!(
            rows.iter().map(|r| r.measure.as_str()).collect::<Vec<_>>(),
            vec![
                "rv_sigma_1d",
                "vol_term",
                "sigma_1d",
                "sigma_7d",
                "qlike_harq",
                "qlike_naive",
                "qlike_mean30"
            ]
        );
        for row in &rows {
            assert!(row.value.is_some(), "{}: {:?}", row.measure, row.absent);
            assert_eq!((row.asof_micros, row.target_micros), (ASOF, ASOF + DAY));
            assert_eq!(
                (row.horizon.as_str(), row.model.as_str(), row.h),
                ("1d", "harq/1d", 1)
            );
            assert!(row.fitted);
            assert_eq!(row.fitted_through_micros, Some(ASOF));
        }
        assert_eq!(found(&rows, "rv_sigma_1d").n_eff, Some(24.0));
        assert_eq!(found(&rows, "vol_term").n_eff, Some(30.0));
        let sigma = found(&rows, "sigma_1d");
        assert_eq!(sigma.n_eff, Some(400.0));
        // Every refit's window starts at the 30th whole day's open.
        assert_eq!(sigma.fit_from_micros, Some(ASOF - 400 * DAY + 29 * DAY));
        assert_eq!(
            found(&rows, "sigma_7d").fit_from_micros,
            sigma.fit_from_micros
        );
        assert_eq!(found(&rows, "vol_term").fit_from_micros, None);
        assert_eq!(
            found(&rows, "vol_term").params,
            r#"{"eval_days": 60, "lags": [1, 7, 30], "min_train": 100, "model": "harq", "rv": "1h log returns, whole UTC days"}"#
        );
        // A week's variance is more than a day's.
        assert!(found(&rows, "sigma_7d").value > sigma.value);
    }

    #[test]
    fn sixty_judged_days() {
        let (rows, _) = rows(&one("BTC", hourly(300, ASOF)), ASOF, &run());
        for measure in ["qlike_harq", "qlike_naive", "qlike_mean30"] {
            let row = found(&rows, measure);
            assert_eq!(row.n_eff, Some(60.0));
            assert!(row.value.unwrap() >= 0.0);
        }
    }

    #[test]
    fn a_judged_day_needs_the_day_after_it_whole() {
        // An hour missing twenty days back: that day is not whole, so the
        // origin before it has no day to be judged against.
        let mut bars = hourly(300, ASOF);
        let hole = bars.len() - 20 * 24 + 5;
        bars.remove(hole);
        let (rows, _) = rows(&one("BTC", bars), ASOF, &run());
        assert_eq!(found(&rows, "sigma_1d").n_eff, Some(299.0));
        assert_eq!(found(&rows, "qlike_harq").n_eff, Some(59.0));
    }

    #[test]
    fn a_perpetual_listed_five_weeks_ago_is_absent_with_its_count() {
        let (rows, instruments) = rows(&one("NEW", hourly(35, ASOF)), ASOF, &run());
        assert_eq!((rows.len(), instruments), (7, 1));
        for row in &rows {
            assert_eq!(
                row.absent.as_deref(),
                Some(
                    "35 whole days, under 190: 100 to train, 30 for the monthly mean, 60 to judge"
                )
            );
            assert!(!row.fitted);
            assert_eq!((row.fitted_through_micros, row.n_eff), (None, None));
            assert_eq!(row.target_micros, ASOF + DAY);
        }
        // 189 is one short, 190 is enough.
        let (rows, _) = super::rows(&one("NEW", hourly(189, ASOF)), ASOF, &run());
        assert!(
            rows[0]
                .absent
                .as_deref()
                .unwrap()
                .starts_with("189 whole days, under 190")
        );
        let (rows, _) = super::rows(&one("NEW", hourly(190, ASOF)), ASOF, &run());
        assert!(rows.iter().all(|r| r.value.is_some()));
    }

    #[test]
    fn a_day_with_a_missing_hour_is_absent() {
        let mut bars = hourly(300, ASOF);
        let last = bars.len();
        bars.remove(last - 7);
        let (rows, _) = rows(&one("BTC", bars), ASOF, &run());
        assert_eq!(rows.len(), 7);
        for row in &rows {
            assert_eq!(
                row.absent.as_deref(),
                Some("the day to the asof is not whole on the tape")
            );
        }
    }

    #[test]
    fn an_instrument_with_no_bar_by_the_day_writes_nothing() {
        let later = hourly(5, ASOF + 30 * DAY);
        let (rows, instruments) = rows(&one("LATE", later), ASOF, &run());
        assert_eq!((rows.len(), instruments), (0, 0));
    }

    #[test]
    fn later_bars_removed() {
        // A tape holding bars to 2026-12-10, computed for the day ending 39
        // days before, and again on a copy holding no bar after that instant.
        let all = hourly(400, ASOF);
        let named = ASOF - 39 * DAY;
        let cut: Vec<Bar> = all
            .iter()
            .filter(|b| b.close_ts <= named)
            .copied()
            .collect();
        let whole = rows(&one("BTC", all.clone()), named, &run());
        let copy = rows(&one("BTC", cut.clone()), named, &run());
        assert_eq!(whole, copy);
        assert_eq!(found(&whole.0, "sigma_1d").n_eff, Some(361.0));
        // With the guard taken out the later bars are read, and the rows
        // differ: the guard is what keeps them out.
        let unguarded = rows_reading(&one("BTC", all), named, &run(), false);
        assert_ne!(unguarded, whole);
        assert_eq!(rows_reading(&one("BTC", cut), named, &run(), false), whole);
    }

    #[test]
    fn the_designs_of_a_day_are_measured() {
        let bars = one("BTC", hourly(300, ASOF));
        let c = conditioning(&bars, ASOF);
        // 61 origins at two horizons for the one instrument.
        assert_eq!(c.designs, 122);
        // Mostly units: an intercept of 1 beside a variance near 1e-4.
        assert!(c.raw > 1e4 && c.scaled < c.raw / 100.0, "{c:?}");
        assert!(c.scaled >= 1.0);
        // An instrument with too few days fits nothing.
        assert_eq!(conditioning(&one("NEW", hourly(35, ASOF)), ASOF).designs, 0);
    }

    #[test]
    fn a_filtered_forecast_says_so() {
        // Days that alternate quiet and loud, then one far louder than any:
        // the fitted line gives a variance under every training target.
        let mut bars = Vec::new();
        let days = 200;
        let from = ASOF - days * DAY;
        let mut close = 100.0f64;
        for k in -1..days * 24 {
            let day = k.div_euclid(24);
            let size = if day == days - 1 {
                0.02
            } else if day % 2 == 0 {
                0.002 * (1.0 + 0.01 * (day * 7 % 11) as f64)
            } else {
                0.005 * (1.0 + 0.01 * (day * 5 % 13) as f64)
            };
            close *= (if k % 2 == 0 { size } else { -size }).exp();
            let ts = from + k * HOUR;
            bars.push(Bar {
                ts,
                close_ts: ts + HOUR,
                close,
            });
        }
        let (rows, _) = rows(&one("SWING", bars), ASOF, &run());
        let sigma = found(&rows, "sigma_1d");
        assert!(
            sigma.params.contains(r#""filtered": true"#),
            "{}",
            sigma.params
        );
        assert!(
            found(&rows, "sigma_7d")
                .params
                .contains(r#""filtered": true"#)
        );
        assert!(sigma.value.unwrap() > 0.0);
        assert!(!found(&rows, "qlike_harq").params.contains("filtered"));
        assert!(!found(&rows, "vol_term").params.contains("filtered"));
    }
}
