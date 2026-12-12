//! `cascade`: forced closures inferred from open interest, hour by hour
//! (Tier 16).
//!
//! Hyperliquid's public trades carry no liquidation flag, so, as the research
//! on cascades does (observing "consequences of forced liquidation, open
//! interest and aggressor flow, rather than liquidations themselves"), each
//! minute is judged from the tape's marks:
//!
//! - r, the mark's log return over the minute, and d, the log change of open
//!   interest; **consecutive minutes only**, so an outage is not a crash;
//! - each as a robust z (median and MAD) against the 24 hours of minutes
//!   before the hour;
//! - a **long liquidation** minute has z_r ≤ −4 and z_d ≤ −4, a **short
//!   squeeze** minute z_r ≥ +4 and z_d ≤ −4, and in both the closed notional
//!   (−ΔOI × mark) at least max($250k, 0.25% of open interest);
//! - same-sign flagged minutes at most 2 minutes apart are one event, and an
//!   event counts only when it closed at least 1% of the open interest
//!   standing when it began (the cumulative condition the cascade studies
//!   apply): a single tail minute is not a cascade.
//!
//! The notional is an **upper bound** on what was forced: open interest also
//! falls on voluntary closes and on auto-deleveraging.
//!
//! The 25 hours of marks are folded to minutes as they are read, a day's
//! partition at a time: what is held is a last mark and open interest per
//! instrument and minute.

use std::collections::BTreeMap;
use std::path::Path;

use galata_quant::robust;

use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::declared::Carry;
use crate::marks;
use crate::rows::Row;

/// The signal's name.
pub const SIGNAL: &str = "cascade";
const HORIZON: &str = "1h";
const HOUR: i64 = 3_600_000_000;
const MIN: i64 = 60_000_000;
const TRAIL_MIN: i64 = 1440;
const TRAIL_FLOOR: usize = 720;
const Z: f64 = 4.0;
const FLOOR_USD: f64 = 250_000.0;
const FLOOR_SHARE: f64 = 0.0025;
const MERGE_GAP: i64 = 2;
const EVENT_SHARE: f64 = 0.01;
const MEASURES: [&str; 6] = [
    "liq_long_usd",
    "liq_short_usd",
    "liq_intensity",
    "cascade_events",
    "largest_event_usd",
    "max_joint_z",
];

/// One minute of one instrument: its last mark and open interest, with r and
/// d against the minute before when that minute is there.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Minute {
    /// The minute's start.
    pub minute: i64,
    pub mark: f64,
    pub open_interest: f64,
    /// The mark's log return, when the minute before is there.
    pub r: Option<f64>,
    /// Open interest's log change, when the minute before is there.
    pub d: Option<f64>,
    /// Open interest in the row before less this one's, whenever a row is before.
    pub closed: Option<f64>,
}

/// Minutes from each one's last (mark, open interest), in time order.
pub fn minutes(last: &BTreeMap<i64, (f64, f64)>) -> Vec<Minute> {
    let mut out: Vec<Minute> = Vec::with_capacity(last.len());
    for (minute, (mark, open_interest)) in last {
        let before = out.last().copied();
        let consecutive = before.filter(|b| minute - b.minute == MIN);
        out.push(Minute {
            minute: *minute,
            mark: *mark,
            open_interest: *open_interest,
            r: consecutive.map(|b| mark.ln() - b.mark.ln()),
            d: consecutive.map(|b| open_interest.ln() - b.open_interest.ln()),
            closed: before.map(|b| b.open_interest - open_interest),
        });
    }
    out
}

/// A minute's last print: its receipt and place, then its mark and open interest.
type Kept = ((i64, u64), (f64, f64));

/// The hour that closed, if no cascade for it is stored yet.
pub fn compute(declared: &Carry, tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole period on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, HOUR, &["marks"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "cascade: nothing new since {}",
            calc::minute(stored.unwrap_or_default())
        )));
    };
    let lo = asof - HOUR;
    // instrument -> minute -> the receipt kept and its (mark, open interest).
    let mut last: BTreeMap<String, BTreeMap<i64, Kept>> = BTreeMap::new();
    let mut place = 0u64;
    marks::received(tape, None, lo - (TRAIL_MIN + 2) * MIN, asof, |print| {
        place += 1;
        let (Some(mark), Some(open_interest)) = (print.mark, print.open_interest) else {
            return;
        };
        if mark <= 0.0 || open_interest <= 0.0 {
            return;
        }
        let order = (print.recv, place);
        let of = match last.get_mut(print.ticker) {
            Some(of) => of,
            None => last.entry(print.ticker.to_string()).or_default(),
        };
        let held = of
            .entry(print.recv.div_euclid(MIN) * MIN)
            .or_insert((order, (mark, open_interest)));
        if order >= held.0 {
            *held = (order, (mark, open_interest));
        }
    })?;
    let mut out = Outcome::default();
    for (ticker, of) in &last {
        let kept: BTreeMap<i64, (f64, f64)> = of.iter().map(|(m, (_, v))| (*m, *v)).collect();
        out.rows.extend(rows(
            declared.dex(ticker),
            ticker,
            asof,
            &minutes(&kept),
            run,
        ));
    }
    out.said.push(format!(
        "cascade: {} instruments for the hour to {}",
        last.len(),
        calc::minute(asof)
    ));
    Ok(out)
}

/// One instrument's six measures for the hour to `asof`.
pub fn rows(dex: &str, ticker: &str, asof: i64, mins: &[Minute], run: &Run) -> Vec<Row> {
    let lo = asof - HOUR;
    let params = J::Map(vec![
        ("dex", J::text(dex)),
        ("z", J::Float(Z)),
        ("trail_minutes", J::Int(TRAIL_MIN)),
        ("floor_usd", J::Float(FLOOR_USD)),
        ("floor_share", J::Float(FLOOR_SHARE)),
        ("merge_gap_minutes", J::Int(MERGE_GAP)),
        ("event_share", J::Float(EVENT_SHARE)),
    ]);
    let mut sheet = Sheet::new(run, HORIZON, ticker, asof, "oi-drop/robust-z", &params);

    let trail: Vec<&Minute> = mins
        .iter()
        .filter(|m| m.minute < lo && m.r.is_some())
        .collect();
    let hour: Vec<&Minute> = mins
        .iter()
        .filter(|m| m.minute >= lo && m.minute < asof)
        .collect();
    let scales = (trail.len() >= TRAIL_FLOOR)
        .then(|| {
            let r: Vec<f64> = trail.iter().filter_map(|m| m.r).collect();
            let d: Vec<f64> = trail.iter().filter_map(|m| m.d).collect();
            robust::location_scale(&r).zip(robust::location_scale(&d))
        })
        .flatten();
    let Some((zr, zd)) = scales else {
        let why = if trail.len() < TRAIL_FLOOR {
            format!(
                "{} consecutive minutes in the 24 hours before, under {TRAIL_FLOOR}",
                trail.len()
            )
        } else {
            "the trailing minutes do not vary".to_string()
        };
        sheet.absent(&MEASURES, &why, None);
        return sheet.rows;
    };
    if !hour.iter().any(|m| m.r.is_some()) {
        sheet.absent(&MEASURES, "no consecutive minutes in the hour", None);
        return sheet.rows;
    }

    struct Event {
        long: bool,
        notional: f64,
        last: i64,
        coins: f64,
        standing: f64,
    }
    let mut events: Vec<Event> = Vec::new();
    let mut joint = 0.0f64;
    for m in &hour {
        let (Some(r), Some(d), Some(closed)) = (m.r, m.d, m.closed) else {
            continue;
        };
        let (z_r, z_d) = ((r - zr.0) / zr.1, (d - zd.0) / zd.1);
        if z_d < 0.0 {
            joint = joint.max(z_r.abs().min(-z_d));
        }
        let notional = closed.max(0.0) * m.mark;
        let floor = FLOOR_USD.max(FLOOR_SHARE * m.open_interest * m.mark);
        if !(z_d <= -Z && notional >= floor && z_r.abs() >= Z) {
            continue;
        }
        let long = z_r < 0.0;
        match events.last_mut() {
            Some(e) if e.long == long && m.minute - e.last <= (MERGE_GAP + 1) * MIN => {
                e.notional += notional;
                e.last = m.minute;
                e.coins += closed;
            }
            _ => events.push(Event {
                long,
                notional,
                last: m.minute,
                coins: closed,
                // The open interest standing before the minute, for the event's share.
                standing: m.open_interest + closed,
            }),
        }
    }
    events.retain(|e| e.coins >= EVENT_SHARE * e.standing);
    let side = |long: bool| -> f64 {
        events
            .iter()
            .filter(|e| e.long == long)
            .fold(0.0, |sum, e| sum + e.notional)
    };
    let (long_usd, short_usd) = (side(true), side(false));
    let notionals: Vec<f64> = hour.iter().map(|m| m.open_interest * m.mark).collect();
    let oi_usd = calc::mean(&notionals);
    let n = Some(hour.len() as f64);
    sheet.put("liq_long_usd", Some(long_usd), None, n);
    sheet.put("liq_short_usd", Some(short_usd), None, n);
    sheet.put(
        "liq_intensity",
        (oi_usd > 0.0).then(|| (long_usd + short_usd) / oi_usd),
        Some("no open interest"),
        n,
    );
    sheet.put("cascade_events", Some(events.len() as f64), None, n);
    sheet.put(
        "largest_event_usd",
        Some(events.iter().fold(0.0, |max, e| e.notional.max(max))),
        None,
        n,
    );
    sheet.put("max_joint_z", Some(joint), None, n);
    sheet.rows
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-02 15:00 UTC.
    const ASOF: i64 = 1_796_223_600_000_000;

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + 15 * MIN,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// 1,500 minutes to the asof: a small deterministic wobble in mark and
    /// open interest, with `shocks` (minutes before the asof, return, change
    /// of open interest) applied and `skip` minutes missing.
    fn marks(shocks: &[(i64, f64, f64)], skip: &[i64]) -> Vec<Minute> {
        let (mut mark, mut oi) = (100.0f64, 1_000_000.0f64);
        let mut last = BTreeMap::new();
        for k in (1..=1500).rev() {
            let wobble =
                |salt: i64| (((k * 7919 + salt * 104_729) % 2001) as f64 - 1000.0) / 1000.0;
            mark *= (0.0002 * wobble(1)).exp();
            oi *= (0.0002 * wobble(2)).exp();
            for (at, r, d) in shocks {
                if *at == k {
                    mark *= r.exp();
                    oi *= d.exp();
                }
            }
            if !skip.contains(&k) {
                last.insert(ASOF - k * MIN, (mark, oi));
            }
        }
        minutes(&last)
    }

    fn got(mins: &[Minute]) -> Vec<Row> {
        rows("main", "BTC", ASOF, mins, &run())
    }

    fn value(rows: &[Row], measure: &str) -> Option<f64> {
        rows.iter().find(|r| r.measure == measure).unwrap().value
    }

    #[test]
    fn a_quiet_hour_has_no_cascade() {
        let rows = got(&marks(&[], &[]));
        assert_eq!(rows.len(), 6);
        assert_eq!(value(&rows, "cascade_events"), Some(0.0));
        assert_eq!(value(&rows, "liq_long_usd"), Some(0.0));
        assert_eq!(value(&rows, "largest_event_usd"), Some(0.0));
        assert!(value(&rows, "max_joint_z").unwrap() < 4.0);
        assert!(rows.iter().all(|r| r.n_eff == Some(60.0)));
        assert_eq!(
            rows[0].params,
            "{\"dex\": \"main\", \"event_share\": 0.01, \"floor_share\": 0.0025, \"floor_usd\": 250000.0, \"merge_gap_minutes\": 2, \"trail_minutes\": 1440, \"z\": 4.0}"
        );
    }

    #[test]
    fn a_crash_with_open_interest_falling_is_a_long_liquidation() {
        // Two minutes, one apart, each closing 1.5% of open interest on a 1% fall.
        let rows = got(&marks(&[(30, -0.01, -0.015), (28, -0.01, -0.015)], &[]));
        assert_eq!(value(&rows, "cascade_events"), Some(1.0));
        let long = value(&rows, "liq_long_usd").unwrap();
        assert!(long > 2_500_000.0 && long < 3_500_000.0, "{long}");
        assert_eq!(value(&rows, "liq_short_usd"), Some(0.0));
        assert_eq!(value(&rows, "largest_event_usd"), Some(long));
        assert!(value(&rows, "max_joint_z").unwrap() > 4.0);
        assert!(value(&rows, "liq_intensity").unwrap() > 0.02);
    }

    #[test]
    fn a_squeeze_is_short_and_a_separate_event() {
        let rows = got(&marks(&[(40, -0.01, -0.02), (10, 0.01, -0.02)], &[]));
        assert_eq!(value(&rows, "cascade_events"), Some(2.0));
        assert!(value(&rows, "liq_long_usd").unwrap() > 0.0);
        assert!(value(&rows, "liq_short_usd").unwrap() > 0.0);
    }

    #[test]
    fn a_single_tail_minute_under_one_percent_is_not_a_cascade() {
        // 0.5% of open interest closed: flagged, and short of an event.
        let rows = got(&marks(&[(30, -0.01, -0.005)], &[]));
        assert_eq!(value(&rows, "cascade_events"), Some(0.0));
        assert!(value(&rows, "max_joint_z").unwrap() > 4.0);
    }

    #[test]
    fn a_price_move_without_open_interest_falling_is_no_cascade() {
        let rows = got(&marks(&[(30, -0.02, 0.0)], &[]));
        assert_eq!(value(&rows, "cascade_events"), Some(0.0));
        assert_eq!(value(&rows, "liq_long_usd"), Some(0.0));
    }

    #[test]
    fn an_outage_is_not_a_crash() {
        // The fall happens across missing minutes: no consecutive pair spans it.
        let skip: Vec<i64> = (26..=30).collect();
        let rows = got(&marks(&[(28, -0.05, -0.05)], &skip));
        assert_eq!(value(&rows, "cascade_events"), Some(0.0));
        assert_eq!(rows[0].n_eff, Some(55.0));
    }

    #[test]
    fn no_cascade_without_a_trailing_day() {
        let all = marks(&[], &[]);
        let short: Vec<Minute> = all[all.len() - 700..].to_vec();
        let rows = got(&short);
        assert!(rows.iter().all(|r| r.value.is_none()));
        assert_eq!(
            rows[0].absent.as_deref(),
            Some("640 consecutive minutes in the 24 hours before, under 720")
        );
        // An hour with no minutes at all.
        let before: Vec<Minute> = all
            .iter()
            .copied()
            .filter(|m| m.minute < ASOF - HOUR)
            .collect();
        assert_eq!(
            got(&before)[0].absent.as_deref(),
            Some("no consecutive minutes in the hour")
        );
    }
}
