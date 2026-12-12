//! `moments`: each instrument's realized skewness and kurtosis, day by day
//! (Tier 16).
//!
//! Amaya, Christoffersen, Jacobs and Vasquez (2015) from 5-minute log returns
//! (`galata_quant::moments`), once a UTC day has closed:
//!
//! - `realized_vol_1d`, √RV over the day's returns;
//! - `realized_skew_1d` = √N·Σr³/RV^{3/2} and `realized_kurt_1d` = N·Σr⁴/RV²;
//! - `realized_skew_7d` and `realized_kurt_7d`, the mean of the last 7 days'
//!   daily values, as they average their weekly measure, with 4 valid days
//!   required.
//!
//! In their equity cross-section, and in crypto (Jia, Liu and Yan 2021), low
//! realized skewness is followed by higher returns; kurtosis is the weaker
//! signal. **N is the returns actually there**: a 5-minute bar exists only
//! when all its minutes traded, and a return across a hole is dropped, so a
//! session instrument's closed hours and reopening jump neither inflate N nor
//! land in r³ and r⁴. A day under 50 returns has no moments.
//!
//! **An xyz perp's moments are its external session's**
//! ([`crate::sessions`]). Outside CME Globex hours trade.xyz's oracle follows
//! the venue's own book, and at the reopen it snaps to the underlying's
//! price: one such 5-minute return held 93% of XYZ100's Σr⁴ on 27 September.
//! As Amaya et al. leave out the overnight return, a return is kept only when
//! both its bars lie wholly in session, so the weekend, the daily break and
//! the jump out of each are dropped.
//!
//! One reason here the Python calculator never wrote: a day past the
//! closures file's end has no session, so a session instrument's figures are
//! absent, naming the file's end.

use std::collections::BTreeMap;
use std::path::Path;

use galata_quant::moments::{self, Moments};

use crate::bars::{self, Bar};
use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::declared::Carry;
use crate::rows::Row;
use crate::sessions::{self, Closures};

/// The signal's name.
pub const SIGNAL: &str = "moments";
const HORIZON: &str = "1d";
const DAY: i64 = 86_400_000_000;
const MINUTE: i64 = 60_000_000;
const FIVE: i64 = 5 * MINUTE;
const MIN_N: usize = 50;
const WEEK_DAYS: i64 = 7;
const MIN_DAYS: usize = 4;

/// Whether a return, to a 5-minute close, spans two bars wholly in the
/// external session.
pub fn in_session(close: i64, closed: &Closures) -> Result<bool, String> {
    Ok(sessions::external_share(close - 2 * FIVE, close, closed)? == 1.0)
}

/// The day that closed, if no moments for it are stored yet.
pub fn compute(declared: &Carry, tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole period on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, DAY, &["candles"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "moments: nothing new since {}",
            calc::day(stored.unwrap_or_default())
        )));
    };
    let lo = asof - WEEK_DAYS * DAY;
    // The week and the day before it, read as such: the filter below still
    // decides, the bound only stops the read at what it can keep.
    let minutes = bars::candles_between(tape, "1m", MINUTE, lo - 2 * DAY, i64::MAX)?;
    let closed = Closures::built_in();
    let mut out = Outcome::default();
    let mut instruments = 0;
    for (ticker, fine) in &minutes {
        let five: Vec<Bar> = bars::build(fine, MINUTE, FIVE)
            .into_iter()
            .filter(|bar| bar.close_ts > lo - DAY && bar.close_ts <= asof)
            .collect();
        if five.is_empty() {
            continue;
        }
        instruments += 1;
        let sessioned = declared.dex(ticker) != "main";
        out.rows
            .extend(rows(ticker, asof, &five, sessioned, closed, run));
    }
    out.said.push(format!(
        "moments: {instruments} instruments for the day to {}",
        calc::day(asof)
    ));
    Ok(out)
}

/// Each day's moments over the week to `asof`, by the day's start, from one
/// instrument's 5-minute bars closing in the eight days to `asof`. A day with
/// no return has none.
pub fn days(
    asof: i64,
    five: &[Bar],
    sessioned: bool,
    closed: &Closures,
) -> Result<BTreeMap<i64, Moments>, String> {
    let lo = asof - WEEK_DAYS * DAY;
    let mut returns: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for pair in five.windows(2) {
        let (before, bar) = (pair[0], pair[1]);
        // A return across a hole is none; the week's first may reach back a day.
        if before.close_ts != bar.ts || bar.close_ts <= lo {
            continue;
        }
        if sessioned && !in_session(bar.close_ts, closed)? {
            continue;
        }
        returns
            .entry((bar.close_ts - 1).div_euclid(DAY) * DAY)
            .or_default()
            .push((bar.close / before.close).ln());
    }
    Ok(returns
        .into_iter()
        .map(|(day, r)| (day, moments::realized(&r, MIN_N)))
        .collect())
}

/// One instrument's five measures for the day to `asof`.
pub fn rows(
    ticker: &str,
    asof: i64,
    five: &[Bar],
    sessioned: bool,
    closed: &Closures,
    run: &Run,
) -> Vec<Row> {
    let mut params = vec![
        ("returns", J::text("5m log")),
        ("min_n", J::Int(MIN_N as i64)),
        ("week_days", J::Int(WEEK_DAYS)),
        ("min_days", J::Int(MIN_DAYS as i64)),
    ];
    if sessioned {
        params.push(("session", J::text("external")));
    }
    let mut sheet = Sheet::new(
        run,
        HORIZON,
        ticker,
        asof,
        "realized-moments/5m",
        &J::Map(params),
    );
    let daily = ["realized_vol_1d", "realized_skew_1d", "realized_kurt_1d"];
    let weekly = ["realized_skew_7d", "realized_kurt_7d"];
    let days = match days(asof, five, sessioned, closed) {
        Ok(days) => days,
        Err(why) => {
            sheet.absent(&daily, &why, None);
            sheet.absent(&weekly, &why, None);
            return sheet.rows;
        }
    };

    let today = days.get(&(asof - DAY));
    match today.and_then(|m| m.skew.zip(m.kurt).map(|(skew, kurt)| (m, skew, kurt))) {
        None => {
            let why = format!(
                "{} whole 5-minute returns in the day{}, under {MIN_N}",
                today.map_or(0, |m| m.n),
                if sessioned {
                    " in the external session"
                } else {
                    ""
                }
            );
            sheet.absent(&daily, &why, None);
        }
        Some((m, skew, kurt)) => {
            let n = Some(m.n as f64);
            sheet.put(daily[0], Some(m.rv.sqrt()), None, n);
            sheet.put(daily[1], Some(skew), None, n);
            sheet.put(daily[2], Some(kurt), None, n);
        }
    }

    let valid: Vec<(f64, f64)> = days.values().filter_map(|m| m.skew.zip(m.kurt)).collect();
    if valid.len() < MIN_DAYS {
        let why = format!(
            "{} days with moments in the last {WEEK_DAYS}, under {MIN_DAYS}",
            valid.len()
        );
        sheet.absent(&weekly, &why, None);
    } else {
        let n = Some(valid.len() as f64);
        let skews: Vec<f64> = valid.iter().map(|v| v.0).collect();
        let kurts: Vec<f64> = valid.iter().map(|v| v.1).collect();
        sheet.put(weekly[0], Some(calc::mean(&skews)), None, n);
        sheet.put(weekly[1], Some(calc::mean(&kurts)), None, n);
    }
    sheet.rows
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-05 00:00 UTC, a Saturday: the day that closed is a Friday.
    const ASOF: i64 = 1_796_428_800_000_000;

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + 20 * MINUTE,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// 5-minute bars closing in `(from, to]`, the close stepping up and down
    /// by `a` in turn.
    fn bars(from: i64, to: i64, a: f64) -> Vec<Bar> {
        let mut out = Vec::new();
        let (mut close_ts, mut k) = (from + FIVE, 0u32);
        while close_ts <= to {
            out.push(Bar {
                ts: close_ts - FIVE,
                close_ts,
                close: 100.0 * if k % 2 == 0 { 1.0 } else { a.exp() },
            });
            close_ts += FIVE;
            k += 1;
        }
        out
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    #[test]
    fn a_whole_day_and_week_of_an_instrument_that_never_closes() {
        let five = bars(ASOF - 8 * DAY, ASOF, 0.001);
        let rows = rows("BTC", ASOF, &five, false, Closures::built_in(), &run());
        assert_eq!(rows.len(), 5);
        let vol = found(&rows, "realized_vol_1d");
        assert_eq!(vol.n_eff, Some(288.0));
        assert!((vol.value.unwrap() - 0.001 * 288f64.sqrt()).abs() < 1e-12);
        // Steps of one size: no skew, and a kurtosis of one.
        assert!(found(&rows, "realized_skew_1d").value.unwrap().abs() < 1e-9);
        assert!((found(&rows, "realized_kurt_1d").value.unwrap() - 1.0).abs() < 1e-9);
        let week = found(&rows, "realized_kurt_7d");
        assert_eq!(week.n_eff, Some(7.0));
        assert!((week.value.unwrap() - 1.0).abs() < 1e-9);
        assert!(!vol.params.contains("session"));
    }

    #[test]
    fn a_day_under_fifty_returns_is_absent() {
        // Bars for the day's last three hours only: 36 bars, 35 returns.
        let five = bars(ASOF - 3 * 3_600_000_000, ASOF, 0.001);
        let rows = rows("BTC", ASOF, &five, false, Closures::built_in(), &run());
        for measure in ["realized_vol_1d", "realized_skew_1d", "realized_kurt_1d"] {
            assert_eq!(
                found(&rows, measure).absent.as_deref(),
                Some("35 whole 5-minute returns in the day, under 50")
            );
        }
        assert_eq!(
            found(&rows, "realized_skew_7d").absent.as_deref(),
            Some("0 days with moments in the last 7, under 4")
        );
    }

    #[test]
    fn a_session_instrument_counts_only_its_external_session() {
        let five = bars(ASOF - 8 * DAY, ASOF + DAY, 0.001);
        // Friday: Globex closes at 17:00 New York, 22:00 UTC in winter.
        let friday = rows("GOLD", ASOF, &five, true, Closures::built_in(), &run());
        let vol = found(&friday, "realized_vol_1d");
        assert_eq!(vol.n_eff, Some(264.0));
        assert!(vol.params.contains("\"session\": \"external\""));
        // Saturday has no session at all.
        let saturday = rows(
            "GOLD",
            ASOF + DAY,
            &five,
            true,
            Closures::built_in(),
            &run(),
        );
        assert_eq!(
            found(&saturday, "realized_vol_1d").absent.as_deref(),
            Some("0 whole 5-minute returns in the day in the external session, under 50")
        );
    }
}
