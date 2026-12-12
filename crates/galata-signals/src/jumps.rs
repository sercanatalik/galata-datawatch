//! `jumps`: how much of each instrument's last day was discontinuous
//! (Tier 16).
//!
//! Lee and Mykland's (2008) test judges each 5-minute return against a local
//! bipower scale made only of the returns before it
//! (`galata_quant::jumps::lee_mykland`), after Boudt, Croux and Laurent's
//! (2011) robust hour-of-day factor, fitted here on the days **before** the
//! 24-hour window so that it never sees the returns it scales. Over the
//! window:
//!
//! - Huang and Tauchen's (2005) relative jump, RJ = (RV − BV)/RV, reported as
//!   the jump share max(RJ, 0), and its ratio statistic
//!   z = RJ / √(θ M⁻¹ max(1, TQ/BV²)), θ = (π/2)² + π − 5, one-sided N(0, 1)
//!   under no jump (ABD 2007 eq. 19–20; Dumitru and Urga for the small-sample
//!   factors M/(M − 1) on BV and M/(M − 2) on TQ);
//! - the flagged bars counted and their squared returns shared by sign: Lee
//!   and Wang (2024, crypto) find positive-jump variance predicts negative
//!   returns;
//! - a jump intensity Σ exp(−Δt/6 h) over 7 days, a Hawkes intensity with
//!   fixed parameters, by sign.
//!
//! A 24-hour window recomputed at every 5m close overlaps the last almost
//! entirely: `rj_z_24h` is a smoothed state, not a fresh test each run.
//!
//! It follows its bars' closes: the asof is the newest 5-minute close on the
//! tape, and no period can be named.
//!
//! **Kept as the Python calculator has them**, each a case the record has
//! not met: the factor's slot width is taken from the largest slot any
//! instrument has (so a record whose every instrument lacks the day's last
//! hours is refused, or read on a wider slot); a window with no variation
//! ends the run as broken rather than absent; and a return of exactly zero
//! that is a jump counts as a down jump in the intensity.

use std::collections::BTreeMap;
use std::path::Path;

use galata_quant::jumps;

use crate::bars::{self, Bar};
use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::rows::Row;
use crate::store;

/// The signal's name.
pub const SIGNAL: &str = "jumps";
/// Its horizon.
pub const HORIZON: &str = "5m";
const MINUTE: i64 = 60_000_000;
const FIVE: i64 = 5 * MINUTE;
const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
/// 5-minute returns in 24 hours.
const M: usize = 288;
const COVERAGE: f64 = 0.9;
const ALPHA: f64 = 0.01;
const TAU: i64 = 6 * HOUR;
const INTENSITY_DAYS: i64 = 7;
const MEASURES: [&str; 10] = [
    "L_last",
    "jump_last",
    "jumps_up_24h",
    "jumps_down_24h",
    "jump_share_24h",
    "rj_z_24h",
    "jump_var_up_24h",
    "jump_var_down_24h",
    "intensity_up",
    "intensity_down",
];
const NO_SCALE: &str = "the local scale needs 270 returns before the bar";

/// One instrument's 5-minute log returns, a return across a hole left out.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Returns {
    /// Each bar's open.
    pub ts: Vec<i64>,
    /// Each bar's close.
    pub close_ts: Vec<i64>,
    /// ln of its close over the bar before's.
    pub value: Vec<f64>,
}

/// The returns of one instrument's bars.
pub fn returns(bars: &[Bar]) -> Returns {
    let mut out = Returns::default();
    for pair in bars.windows(2) {
        if pair[0].close_ts == pair[1].ts {
            out.ts.push(pair[1].ts);
            out.close_ts.push(pair[1].close_ts);
            out.value.push((pair[1].close / pair[0].close).ln());
        }
    }
    out
}

/// The newest 5-minute close on the tape, if no jumps for it are stored yet.
pub fn compute(tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    let minutes = bars::candles(tape, "1m", MINUTE)?;
    let five: BTreeMap<String, Vec<Bar>> = minutes
        .iter()
        .map(|(ticker, fine)| (ticker.clone(), bars::build(fine, MINUTE, FIVE)))
        .filter(|(_, bars)| !bars.is_empty())
        .collect();
    drop(minutes);
    let Some(asof) = five
        .values()
        .filter_map(|b| b.last())
        .map(|b| b.close_ts)
        .max()
    else {
        return Ok(Outcome::nothing("jumps: no 5m bars".to_string()));
    };
    if store::newest_asof(tape, SIGNAL, HORIZON)?.is_some_and(|stored| asof <= stored) {
        return Ok(Outcome::nothing(format!(
            "jumps: nothing new since {}",
            calc::minute(asof)
        )));
    }
    let of: BTreeMap<String, Returns> = five
        .iter()
        .map(|(ticker, bars)| (ticker.clone(), returns(bars)))
        .filter(|(_, r)| !r.value.is_empty())
        .collect();
    judge(&of, asof, run)
}

/// Every instrument's rows at `asof` from its returns.
pub fn judge(of: &BTreeMap<String, Returns>, asof: i64, run: &Run) -> Result<Outcome, Fail> {
    let mut out = Outcome::default();
    let absent = |out: &mut Outcome, why: &str| {
        for ticker in of.keys() {
            let mut sheet = Sheet::new(run, HORIZON, ticker, asof, MODEL, &params(None));
            sheet.absent(&MEASURES, why, None);
            out.rows.append(&mut sheet.rows);
        }
        out.said.push(format!("jumps: absent, {why}"));
    };
    let Some(start) = of.values().filter_map(|r| r.ts.first()).min().copied() else {
        out.said.push("jumps: absent, no returns".to_string());
        return Ok(out);
    };
    // The factor is fitted on the days before the 24-hour window.
    let cut = asof - DAY;
    if start >= cut {
        let why = format!(
            "start ({}) must be before end ({})",
            calc::spoken(start),
            calc::spoken(cut)
        );
        absent(&mut out, &why);
        return Ok(out);
    }
    let factors: BTreeMap<&str, Vec<jumps::Factor>> = of
        .iter()
        .map(|(ticker, r)| {
            let some: Vec<Option<f64>> = r.value.iter().copied().map(Some).collect();
            let fitted =
                jumps::periodicity(&r.ts, &r.close_ts, &some, 60, M as f64, Some((start, cut)));
            (ticker.as_str(), fitted)
        })
        .collect();
    // The slot width is read back off the table: the largest slot any
    // instrument has, plus one, must tile the day.
    let Some(slots) = factors.values().flatten().map(|f| f.slot + 1).max() else {
        return Err(Fail::Broken(
            "the hour-of-day factor has no slot: no day before the window has half its returns"
                .to_string(),
        ));
    };
    let width = 1440 / slots;
    if width * slots != 1440 {
        absent(
            &mut out,
            &format!("a periodicity with {slots} slots does not tile the day"),
        );
        return Ok(out);
    }
    for (ticker, r) in of {
        let by_slot: BTreeMap<u32, f64> = factors[ticker.as_str()]
            .iter()
            .map(|f| (f.slot, f.factor))
            .collect();
        let factor: Vec<Option<f64>> =
            r.ts.iter()
                .map(|ts| by_slot.get(&jumps::slot_of(*ts, width)).copied())
                .collect();
        let some: Vec<Option<f64>> = r.value.iter().copied().map(Some).collect();
        let judged = match jumps::lee_mykland(&some, Some(&factor), jumps::window(M), M, ALPHA) {
            Ok(judged) => judged,
            Err(why) => {
                let mut again = Outcome::default();
                absent(&mut again, &why.reason);
                return Ok(again);
            }
        };
        out.rows.extend(rows(ticker, asof, r, &judged, run)?);
    }
    out.said.push(format!(
        "jumps: {} instruments at {}",
        of.len(),
        calc::minute(asof)
    ));
    Ok(out)
}

const MODEL: &str = "lee-mykland/huang-tauchen";

fn params(last_bar: Option<i64>) -> J {
    J::Map(vec![
        ("alpha", J::Float(ALPHA)),
        ("rule", J::text("gumbel")),
        ("window_bars", J::Int(M as i64)),
        ("tau_hours", J::Int(6)),
        ("last_bar_micros", last_bar.map_or(J::Null, J::Int)),
    ])
}

/// One instrument's ten measures at `asof`, from its judged returns.
pub fn rows(
    ticker: &str,
    asof: i64,
    r: &Returns,
    judged: &jumps::Judged,
    run: &Run,
) -> Result<Vec<Row>, Fail> {
    let last = r.value.len() - 1;
    let last_close = r.close_ts[last];
    let mut sheet = Sheet::new(run, HORIZON, ticker, asof, MODEL, &params(Some(last_close)));
    sheet.put("L_last", judged.l[last], Some(NO_SCALE), None);
    sheet.put(
        "jump_last",
        judged.l[last].map(|_| f64::from(u8::from(judged.jump[last]))),
        Some(NO_SCALE),
        None,
    );

    let window: Vec<usize> = (0..=last)
        .filter(|i| r.close_ts[*i] > last_close - DAY)
        .collect();
    let n = Some(window.len() as f64);
    if (window.len() as f64) < COVERAGE * M as f64 {
        let why = format!(
            "{} 5m returns in the 24 hours to the last bar, under {}",
            window.len(),
            (COVERAGE * M as f64) as i64
        );
        sheet.absent(&MEASURES[2..8], &why, n);
    } else {
        let values: Vec<f64> = window.iter().map(|i| r.value[*i]).collect();
        // A window with no variation ends the run, as the Python calculator's does.
        let found = jumps::ratio(&values).map_err(|why| Fail::Broken(why.reason))?;
        let side = |up: bool| -> Vec<f64> {
            window
                .iter()
                .filter(|i| judged.jump[**i])
                .map(|i| r.value[*i])
                .filter(|x| if up { *x > 0.0 } else { *x < 0.0 })
                .collect()
        };
        let (up, down) = (side(true), side(false));
        let squares = |values: &[f64]| values.iter().map(|x| x * x).sum::<f64>();
        sheet.put("jumps_up_24h", Some(up.len() as f64), None, n);
        sheet.put("jumps_down_24h", Some(down.len() as f64), None, n);
        sheet.put("jump_share_24h", Some(found.share), None, n);
        sheet.put("rj_z_24h", Some(found.z), None, n);
        sheet.put("jump_var_up_24h", Some(squares(&up) / found.rv), None, n);
        sheet.put(
            "jump_var_down_24h",
            Some(squares(&down) / found.rv),
            None,
            n,
        );
    }
    for (up, name) in [(true, "intensity_up"), (false, "intensity_down")] {
        let times: Vec<i64> = (0..=last)
            .filter(|i| judged.jump[*i] && r.close_ts[*i] > asof - INTENSITY_DAYS * DAY)
            .filter(|i| (r.value[*i] > 0.0) == up)
            .map(|i| r.close_ts[i])
            .collect();
        sheet.put(name, Some(jumps::intensity(&times, asof, TAU)), None, None);
    }
    Ok(sheet.rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-05 00:00 UTC.
    const ASOF: i64 = 1_796_428_800_000_000;

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + MINUTE,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// 5-minute bars closing in `(ASOF - days, ASOF]`: returns of a fixed
    /// pseudo-random sequence within ±`a`, and `last` for the final one.
    fn bars(days: i64, a: f64, last: f64) -> Vec<Bar> {
        let n = days * 288;
        let (mut state, mut close) = (0x2545_F491_4F6C_DD1Du64, 100.0f64);
        (0..=n)
            .map(|k| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let u = (state >> 11) as f64 / (1u64 << 53) as f64;
                if k > 0 {
                    close *= if k == n { last } else { a * (2.0 * u - 1.0) }.exp();
                }
                let close_ts = ASOF - (n - k) * FIVE;
                Bar {
                    ts: close_ts - FIVE,
                    close_ts,
                    close,
                }
            })
            .collect()
    }

    fn judged(bars: &[Bar]) -> Vec<Row> {
        let of = BTreeMap::from([("BTC".to_string(), returns(bars))]);
        judge(&of, ASOF, &run()).unwrap().rows
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    #[test]
    fn a_return_across_a_hole_is_none() {
        let mut all = bars(1, 0.001, 0.001);
        all.remove(100);
        let r = returns(&all);
        assert_eq!(r.value.len(), 288 - 2);
        assert!(
            r.ts.iter()
                .zip(&r.close_ts)
                .all(|(ts, close)| close - ts == FIVE)
        );
    }

    #[test]
    fn a_last_bar_far_beyond_its_local_scale_is_a_jump_up() {
        let rows = judged(&bars(10, 0.001, 0.05));
        assert_eq!(rows.len(), 10);
        assert!(found(&rows, "L_last").value.unwrap() > 10.0);
        assert_eq!(found(&rows, "jump_last").value, Some(1.0));
        assert_eq!(found(&rows, "jumps_up_24h").value, Some(1.0));
        assert_eq!(found(&rows, "jumps_down_24h").value, Some(0.0));
        assert_eq!(found(&rows, "jumps_up_24h").n_eff, Some(288.0));
        let share = found(&rows, "jump_share_24h").value.unwrap();
        assert!(share > 0.5 && share < 1.0, "{share}");
        assert!(found(&rows, "jump_var_up_24h").value.unwrap() > 0.5);
        assert_eq!(found(&rows, "jump_var_down_24h").value, Some(0.0));
        // The one jump is at the asof itself: exp(0).
        assert_eq!(found(&rows, "intensity_up").value, Some(1.0));
        assert_eq!(found(&rows, "intensity_down").value, Some(0.0));
        assert!(
            found(&rows, "L_last")
                .params
                .contains(&format!("\"last_bar_micros\": {ASOF}"))
        );
    }

    #[test]
    fn a_quiet_day_has_no_jump() {
        let rows = judged(&bars(10, 0.001, 0.0005));
        assert_eq!(found(&rows, "jump_last").value, Some(0.0));
        assert_eq!(found(&rows, "jumps_up_24h").value, Some(0.0));
        assert_eq!(found(&rows, "intensity_up").value, Some(0.0));
    }

    #[test]
    fn a_record_no_longer_than_the_window_has_no_factor_to_fit() {
        let rows = judged(&bars(1, 0.001, 0.001));
        assert_eq!(rows.len(), 10);
        assert!(rows.iter().all(|r| r.value.is_none()));
        assert_eq!(
            rows[0].absent.as_deref(),
            Some(
                "start (2026-12-04 00:00:00+00:00) must be before end (2026-12-04 00:00:00+00:00)"
            )
        );
    }
}
