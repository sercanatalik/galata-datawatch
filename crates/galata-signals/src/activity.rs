//! `activity`: how unusual each instrument's trading was, hour by hour
//! (Tier 16).
//!
//! Per whole closed hour and instrument, from the tape's trades:
//!
//! - `notional_usd`, `trade_count` and `avg_trade_usd`, the hour as it
//!   traded: stored, so they are the history the rest is judged against;
//! - `volume_z`, `count_z` and `size_z`: robust z (median and MAD) of the log
//!   of each against **the same hour of day, weekdays against weekdays and
//!   weekends against weekends**, over this signal's stored 28 days,
//!   whichever writer stored them. Crypto's activity follows the stock
//!   markets' sessions within the day, and a weekend trades 20–40% below a
//!   weekday, so the hour alone would mistake a Saturday for a lull;
//! - `volume_pct`, the hour's percentile among those same hours: Gervais,
//!   Kaniel and Mingelgrin's (2001) volume shock is a rank against the
//!   stock's own trailing days, not a z;
//! - `large_share`, the share of the hour's notional in trades larger than
//!   the 95th percentile of the previous 24 hours' trade sizes, per
//!   instrument (a fixed dollar cut does not carry across instruments): the
//!   whale share Scaillet, Treccani and Trevisan find ahead of Bitcoin's
//!   jumps.
//!
//! A seasonal figure needs 5 stored hours in its bucket, so it builds for
//! about a week (weekends longer).

use std::collections::BTreeMap;
use std::path::Path;

use galata_quant::robust;

use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::rows::Row;
use crate::store;
use crate::trades;

/// The signal's name.
pub const SIGNAL: &str = "activity";
const HORIZON: &str = "1h";
const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
const HISTORY_DAYS: i64 = 28;
const MIN_BUCKET: usize = 5;
const LARGE_Q: f64 = 0.95;
const RAW: [&str; 3] = ["notional_usd", "trade_count", "avg_trade_usd"];

/// The hour of day an hour *started* at, and whether it was a weekend (UTC).
pub fn bucket(asof: i64) -> (i64, bool) {
    let start = asof - HOUR;
    // The epoch was a Thursday: Saturday and Sunday are days 2 and 3 of its week.
    let weekday = (start.div_euclid(DAY) + 3).rem_euclid(7);
    (start.rem_euclid(DAY) / HOUR, weekday >= 5)
}

/// One instrument's trades around an hour, and its stored raw figures.
#[derive(Debug, Clone, Default)]
pub struct Inputs {
    /// Each trade's notional in the hour, as read.
    pub hour: Vec<f64>,
    /// Each trade's notional in the 24 hours before it.
    pub before: Vec<f64>,
    /// Its stored raw figures of the 28 days before: asof, measure, value.
    pub past: Vec<(i64, String, Option<f64>)>,
}

/// The hour that closed, if no activity for it is stored yet.
pub fn compute(tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    let (asof, stored) = calc::cursor(tape, run, HORIZON, HOUR, &["trades"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "activity: nothing new since {}",
            calc::minute(stored.unwrap_or_default())
        )));
    };
    let lo = asof - HOUR;
    let mut inputs: BTreeMap<String, Inputs> = BTreeMap::new();
    let read = trades::trades(tape, None, asof - DAY - HOUR, asof)?;
    for k in 0..read.len() {
        let of = match inputs.get_mut(&*read.ticker[k]) {
            Some(of) => of,
            None => inputs.entry(read.ticker[k].to_string()).or_default(),
        };
        let usd = read.price[k] * read.size[k];
        if read.ts[k] >= lo {
            of.hour.push(usd);
        } else {
            of.before.push(usd);
        }
    }
    drop(read);
    for row in store::history(tape, SIGNAL, &RAW, asof - HISTORY_DAYS * DAY, asof)? {
        if let Some(of) = inputs.get_mut(&row.ticker) {
            of.past.push((row.asof, row.measure, row.value));
        }
    }
    let mut out = Outcome::default();
    for (ticker, of) in &inputs {
        out.rows.extend(rows(ticker, asof, of, run));
    }
    out.said.push(format!(
        "activity: {} instruments for the hour to {}",
        inputs.len(),
        calc::minute(asof)
    ));
    Ok(out)
}

/// One instrument's eight measures for the hour to `asof`.
pub fn rows(ticker: &str, asof: i64, of: &Inputs, run: &Run) -> Vec<Row> {
    let (hod, weekend) = bucket(asof);
    let params = J::Map(vec![
        ("hour_of_day", J::Int(hod)),
        ("weekend", J::Bool(weekend)),
        ("history_days", J::Int(HISTORY_DAYS)),
        ("min_bucket", J::Int(MIN_BUCKET as i64)),
        ("large_q", J::Float(LARGE_Q)),
    ]);
    let mut sheet = Sheet::new(run, HORIZON, ticker, asof, "seasonal-robust-z", &params);

    if of.hour.is_empty() {
        sheet.absent(
            &[
                RAW[0],
                RAW[1],
                RAW[2],
                "volume_z",
                "count_z",
                "size_z",
                "volume_pct",
                "large_share",
            ],
            "no trades in the hour",
            None,
        );
        return sheet.rows;
    }
    let usd: f64 = of.hour.iter().sum();
    let count = of.hour.len() as f64;
    let now = [usd, count, usd / count];
    for (measure, value) in RAW.iter().zip(now) {
        sheet.put(measure, Some(value), None, Some(count));
    }

    // The same bucket: hours that started at this hour of day, on the same
    // kind of day.
    let mut ranked = false;
    for ((measure, name), now) in RAW.iter().zip(["volume_z", "count_z", "size_z"]).zip(now) {
        let values: Vec<f64> = of
            .past
            .iter()
            .filter(|(at, m, _)| m == measure && bucket(*at) == (hod, weekend))
            .filter_map(|(_, _, value)| value.filter(|v| *v > 0.0))
            .map(f64::ln)
            .collect();
        if values.len() < MIN_BUCKET {
            sheet.put(
                name,
                None,
                Some(&format!(
                    "{} stored {} hours at {hod:02}:00 in the {HISTORY_DAYS} days before, under {MIN_BUCKET}",
                    values.len(),
                    if weekend { "weekend" } else { "weekday" }
                )),
                None,
            );
            continue;
        }
        let n = Some(values.len() as f64);
        sheet.put(
            name,
            robust::robust_z(now.ln(), &values),
            Some("the stored hours do not vary"),
            n,
        );
        if *measure == "notional_usd" {
            sheet.put(
                "volume_pct",
                robust::share_below(usd.ln(), &values),
                None,
                n,
            );
            ranked = true;
        }
    }
    if !ranked {
        sheet.put(
            "volume_pct",
            None,
            Some(&format!("under {MIN_BUCKET} stored hours in the bucket")),
            None,
        );
    }

    if of.before.len() >= 100 {
        let cut = robust::quantile_nearest(&of.before, LARGE_Q).unwrap_or(f64::NAN);
        let large: f64 = of.hour.iter().filter(|usd| **usd > cut).sum();
        sheet.put(
            "large_share",
            Some(large / usd),
            None,
            Some(of.before.len() as f64),
        );
    } else {
        sheet.put(
            "large_share",
            None,
            Some(&format!(
                "{} trades in the 24 hours before, under 100",
                of.before.len()
            )),
            None,
        );
    }
    sheet.rows
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-02 15:00 UTC, a Wednesday.
    const ASOF: i64 = 1_796_223_600_000_000;

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + 15 * 60_000_000,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// The raw figures stored for the same hour of each of `days` days before.
    fn history(days: i64, notional: impl Fn(i64) -> f64) -> Vec<(i64, String, Option<f64>)> {
        let mut out = Vec::new();
        for d in 1..=days {
            let usd = notional(d);
            for (measure, value) in RAW.iter().zip([usd, 100.0, usd / 100.0]) {
                out.push((ASOF - d * DAY, measure.to_string(), Some(value)));
            }
        }
        out
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    #[test]
    fn the_hour_is_its_notional_count_and_size() {
        let of = Inputs {
            hour: vec![100.0, 300.0, 600.0],
            before: vec![1.0; 200],
            past: Vec::new(),
        };
        let rows = rows("BTC", ASOF, &of, &run());
        assert_eq!(rows.len(), 8);
        assert_eq!(found(&rows, "notional_usd").value, Some(1000.0));
        assert_eq!(found(&rows, "trade_count").value, Some(3.0));
        assert!((found(&rows, "avg_trade_usd").value.unwrap() - 1000.0 / 3.0).abs() < 1e-9);
        assert_eq!(found(&rows, "notional_usd").n_eff, Some(3.0));
        assert_eq!(
            found(&rows, "volume_z").absent.as_deref(),
            Some("0 stored weekday hours at 14:00 in the 28 days before, under 5")
        );
        assert_eq!(
            found(&rows, "volume_pct").absent.as_deref(),
            Some("under 5 stored hours in the bucket")
        );
        assert_eq!(
            rows[0].params,
            "{\"history_days\": 28, \"hour_of_day\": 14, \"large_q\": 0.95, \"min_bucket\": 5, \"weekend\": false}"
        );
    }

    #[test]
    fn a_surge_against_its_own_hours_is_a_large_z() {
        let of = Inputs {
            hour: vec![50_000.0; 2],
            before: vec![1.0; 200],
            past: history(27, |d| 10_000.0 * (1.0 + 0.1 * (d % 3) as f64)),
        };
        let rows = rows("BTC", ASOF, &of, &run());
        // 27 days back from a Wednesday hold 19 weekdays.
        let z = found(&rows, "volume_z");
        assert_eq!(z.n_eff, Some(19.0));
        assert!(z.value.unwrap() > 5.0, "{:?}", z.value);
        assert_eq!(found(&rows, "volume_pct").value, Some(1.0));
        // The count was 100 every stored hour: nothing to scale by.
        assert_eq!(
            found(&rows, "count_z").absent.as_deref(),
            Some("the stored hours do not vary")
        );
    }

    #[test]
    fn the_large_trade_share_uses_the_day_before() {
        // The day before: sizes 1 to 200, so the 95th percentile is 190 (rank round(199 × 0.95) = 189).
        let before: Vec<f64> = (1..=200).map(f64::from).collect();
        let of = Inputs {
            hour: vec![100.0, 190.0, 500.0, 210.0],
            before,
            past: Vec::new(),
        };
        let rows = rows("BTC", ASOF, &of, &run());
        let share = found(&rows, "large_share");
        assert_eq!(share.value, Some(710.0 / 1000.0));
        assert_eq!(share.n_eff, Some(200.0));
        let few = Inputs {
            hour: vec![100.0],
            before: vec![1.0; 99],
            past: Vec::new(),
        };
        assert_eq!(
            found(&super::rows("BTC", ASOF, &few, &run()), "large_share")
                .absent
                .as_deref(),
            Some("99 trades in the 24 hours before, under 100")
        );
    }

    #[test]
    fn an_instrument_with_no_trade_in_the_hour_says_so() {
        let of = Inputs {
            before: vec![1.0; 10],
            ..Inputs::default()
        };
        let rows = rows("BTC", ASOF, &of, &run());
        assert_eq!(rows.len(), 8);
        assert!(
            rows.iter()
                .all(|r| r.absent.as_deref() == Some("no trades in the hour"))
        );
    }

    #[test]
    fn a_saturday_is_judged_against_saturdays_and_sundays() {
        // 2026-12-05 was a Saturday: the hour to 01:00 started at midnight.
        let saturday = ASOF + 3 * DAY - 14 * HOUR;
        assert_eq!(bucket(saturday), (0, true));
        assert_eq!(bucket(saturday + DAY), (0, true)); // Sunday
        assert_eq!(bucket(saturday + 2 * DAY), (0, false)); // Monday
        // The hour to Saturday 00:00 started on Friday at 23:00.
        assert_eq!(bucket(saturday - HOUR), (23, false));
        let past: Vec<(i64, String, Option<f64>)> = (1..=28)
            .flat_map(|d| {
                RAW.iter()
                    .map(move |m| (saturday - d * DAY, m.to_string(), Some(1000.0 + d as f64)))
            })
            .collect();
        let of = Inputs {
            hour: vec![2000.0],
            before: vec![1.0; 200],
            past,
        };
        let rows = rows("BTC", saturday, &of, &run());
        // 28 days back hold 8 weekend days at this hour.
        assert_eq!(found(&rows, "volume_z").n_eff, Some(8.0));
        assert!(rows[0].params.contains("\"weekend\": true"));
    }
}
