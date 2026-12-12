//! `carry`: what holding each perpetual earns or pays in funding, hourly
//! (Tier 16).
//!
//! Carry is the return an asset earns if its price stays where it is, known
//! in advance (Koijen, Moskowitz, Pedersen and Vrugt 2018); on a perpetual it
//! is the funding. A high carry predicts crashes (Schmeling, Schrimpf and
//! Todorov, *Crypto carry*, BIS WP 1087), and a smoothed carry predicts
//! better than the last print (KMPV's carry1-12), so the trailing means are
//! the figures.
//!
//! **Settled for carry, live only as a nowcast.** Hyperliquid settles funding
//! every hour at F/8 (F the 8-hour rate; its docs, *Funding*), and
//! `fundingHistory` states it. The live rate pushed with each asset context
//! is the venue's projection for the hour in progress, revised until it
//! settles: `nowcast_apr`, never averaged into carry.
//!
//! **Coverage, not interpolation.** Settled funding reaches the tape through
//! the walk; a trailing mean over the hours that happened to arrive is not a
//! carry. Under 90% coverage a figure is absent, naming the coverage and the
//! last settled hour, so a stopped walk reads as one.
//!
//! Rates are annualised simply, × 8,760 hours.

use std::collections::BTreeMap;
use std::path::Path;

use crate::bars::{self, Bar};
use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::declared::Carry;
use crate::funding;

/// The signal's name.
pub const SIGNAL: &str = "carry";
const HORIZON: &str = "1h";
const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
const HOURS_PER_YEAR: f64 = 8_760.0;
const COVERAGE: f64 = 0.9;
/// The live rate is on the tape only as recently as the hourly projection
/// (at :40) has put it there: at the :15 run the newest is ~35 minutes old.
/// So the nowcast is the last rate received in the hour before the asof, and
/// its receipt time is stated in its params.
const NOWCAST_WINDOW: i64 = HOUR;
const AT_BASELINE: f64 = 1e-12;
const WINDOWS: [(&str, i64); 3] = [("24h", 24), ("7d", 7 * 24), ("30d", 30 * 24)];
const WEEK_HOURS: i64 = 7 * 24;

/// One instrument's inputs at an asof.
#[derive(Debug, Clone, Default)]
pub struct Inputs {
    /// Its settled rate per hour, first settlement of each hour, up to the asof.
    pub rates: BTreeMap<i64, f64>,
    /// Its last live rate received in the hour before the asof: receipt, rate.
    pub live: Option<(i64, f64)>,
    /// Its hourly bars of the 31 days before the asof.
    pub bars: Vec<Bar>,
}

/// The hour before the run's clock, if no carry for it is stored yet.
pub fn compute(declared: &Carry, tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole period on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, HOUR, &["marks", "funding"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "carry: nothing new since {}",
            calc::iso(stored.unwrap_or_default())
        )));
    };
    let mut inputs: BTreeMap<String, Inputs> = BTreeMap::new();
    let settled = funding::settled(tape, None, asof - (90 + 7 + 1) * DAY, asof + 1)?;
    for k in 0..settled.ts.len() {
        let hour = settled.ts[k].div_euclid(HOUR) * HOUR;
        if hour <= asof {
            // The first of an hour, in venue then time order.
            inputs
                .entry(settled.ticker[k].to_string())
                .or_default()
                .rates
                .entry(hour)
                .or_insert(settled.rate[k]);
        }
    }
    drop(settled);
    let live = funding::live(tape, None, asof - NOWCAST_WINDOW, asof + 1, false)?;
    for k in 0..live.recv.len() {
        let held = &mut inputs.entry(live.ticker[k].to_string()).or_default().live;
        if held.is_none_or(|(recv, _)| live.recv[k] >= recv) {
            *held = Some((live.recv[k], live.rate[k]));
        }
    }
    drop(live);
    let mut hourly = bars::candles_between(tape, "1h", HOUR, asof - 31 * DAY, asof)?;
    let mut out = Outcome::default();
    for (ticker, of) in &mut inputs {
        of.bars = hourly.remove(ticker).unwrap_or_default();
        out.rows.extend(rows(declared, ticker, asof, of, run)?);
    }
    out.said.push(format!(
        "carry: {} instruments at {}",
        inputs.len(),
        calc::iso(asof)
    ));
    Ok(out)
}

/// The settled hours in (asof − hours, asof], or why they are too few to
/// average.
fn trailing(rates: &BTreeMap<i64, f64>, asof: i64, hours: i64) -> (Vec<f64>, Option<String>) {
    let window: Vec<f64> = rates
        .range(asof - hours * HOUR + 1..=asof)
        .map(|(_, rate)| *rate)
        .collect();
    if (window.len() as f64) < COVERAGE * hours as f64 {
        let said = match rates.keys().next_back() {
            None => "none on the tape".to_string(),
            Some(last) => calc::iso(*last)[..16].to_string(),
        };
        let why = format!(
            "settled funding covers {} of {hours} hours; the last settled hour is {said}",
            window.len()
        );
        return (window, Some(why));
    }
    (window, None)
}

/// One instrument's nine measures at `asof`.
pub fn rows(
    declared: &Carry,
    ticker: &str,
    asof: i64,
    of: &Inputs,
    run: &Run,
) -> Result<Vec<crate::rows::Row>, String> {
    let dex = declared.dex(ticker);
    let baseline = *declared
        .baselines
        .get(dex)
        .ok_or_else(|| format!("carry.baseline declares no {dex}"))?;
    let stated = |received: Option<i64>| {
        let mut params = vec![
            ("dex", J::text(dex)),
            ("baseline_hourly", J::Float(baseline)),
            ("annualise", J::Int(HOURS_PER_YEAR as i64)),
        ];
        if let Some(received) = received {
            params.push(("received_micros", J::Int(received)));
        }
        J::Map(params)
    };
    let mut sheet = Sheet::new(run, HORIZON, ticker, asof, "settled-funding", &stated(None));

    match of.live {
        Some((received, rate)) => {
            sheet.params(&stated(Some(received)));
            sheet.put("nowcast_apr", Some(rate * HOURS_PER_YEAR), None, None);
            sheet.params(&stated(None));
        }
        None => sheet.put(
            "nowcast_apr",
            None,
            Some("no live rate received in the hour before the asof"),
            None,
        ),
    }

    let mut week_mean = None;
    for (name, hours) in WINDOWS {
        let (window, why) = trailing(&of.rates, asof, hours);
        let mean = why.is_none().then(|| calc::mean(&window));
        if hours == WEEK_HOURS {
            week_mean = mean;
        }
        sheet.put(
            &format!("carry_apr_{name}"),
            mean.map(|m| m * HOURS_PER_YEAR),
            why.as_deref(),
            Some(window.len() as f64),
        );
    }

    let (week, why_week) = trailing(&of.rates, asof, WEEK_HOURS);
    let n_week = Some(week.len() as f64);
    let share = |hit: &dyn Fn(f64) -> bool| {
        week.iter().filter(|rate| hit(**rate)).count() as f64 / week.len() as f64
    };
    sheet.put(
        "excess_apr_7d",
        week_mean.map(|m| (m - baseline) * HOURS_PER_YEAR),
        why_week.as_deref(),
        n_week,
    );
    sheet.put(
        "positive_share_7d",
        week_mean.map(|_| share(&|rate| rate > 0.0)),
        why_week.as_deref(),
        n_week,
    );
    sheet.put(
        "baseline_share_7d",
        week_mean.map(|_| share(&|rate| (rate - baseline).abs() < AT_BASELINE)),
        why_week.as_deref(),
        n_week,
    );

    // The 7-day mean against the 90 daily means before the week.
    let start = asof - WEEK_HOURS * HOUR;
    let mut by_day: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for (hour, rate) in of.rates.range(start - 90 * DAY + 1..=start) {
        by_day
            .entry((hour - 1).div_euclid(DAY))
            .or_default()
            .push(*rate);
    }
    let days: Vec<f64> = by_day
        .values()
        .filter(|rates| rates.len() as f64 >= COVERAGE * 24.0)
        .map(|rates| calc::mean(rates))
        .collect();
    match (week_mean, &why_week) {
        (None, why) => sheet.put("zscore_7d", None, why.as_deref(), None),
        (Some(_), _) if days.len() < 60 => sheet.put(
            "zscore_7d",
            None,
            Some(&format!(
                "{} covered days in the 90 before the week, under 60",
                days.len()
            )),
            None,
        ),
        (Some(week_mean), _) => {
            let (mu, sd) = (calc::mean(&days), calc::std(&days));
            // Identical daily means carry a float-noise deviation (about
            // 1e-21 on rates of 1e-5), which would make a z-score of noise;
            // under 1e-9 of the mean's size it is no deviation at all.
            let flat = sd <= 1e-9 * mu.abs().max(1e-12);
            sheet.put(
                "zscore_7d",
                (!flat).then(|| (week_mean - mu) / sd),
                Some("the 90 daily means do not vary"),
                Some(days.len() as f64),
            );
        }
    }

    let returns: Vec<f64> = of
        .bars
        .windows(2)
        .filter(|pair| pair[0].close_ts == pair[1].ts)
        .map(|pair| (pair[1].close / pair[0].close).ln())
        .collect();
    match (week_mean, &why_week) {
        (None, why) => sheet.put("carry_to_vol_7d", None, why.as_deref(), None),
        (Some(_), _) if returns.len() < 20 * 24 => sheet.put(
            "carry_to_vol_7d",
            None,
            Some(&format!(
                "{} hourly returns in 30 days, under {}",
                returns.len(),
                20 * 24
            )),
            None,
        ),
        (Some(week_mean), _) => {
            let sigma = calc::std(&returns) * HOURS_PER_YEAR.sqrt();
            sheet.put(
                "carry_to_vol_7d",
                (sigma > 0.0).then(|| week_mean * HOURS_PER_YEAR / sigma),
                Some("the hourly returns do not vary"),
                Some(returns.len() as f64),
            );
        }
    }
    Ok(sheet.rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rows::Row;

    /// 2026-09-28 06:00 UTC.
    const ASOF: i64 = 1_790_575_200_000_000;

    fn declared() -> Carry {
        crate::declared::carry(
            "[carry]\nbaseline = { main = 0.0000125, xyz = 0.00000625 }\ndex = { xyz = [\"GOLD\"] }\n",
        )
        .unwrap()
    }

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + 15 * 60_000_000,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// A rate for each of the `hours` settled hours ending `ends` hours before the asof.
    fn settled(hours: i64, ends: i64, rate: impl Fn(i64) -> f64) -> BTreeMap<i64, f64> {
        (0..hours)
            .map(|k| (ASOF - (ends + k) * HOUR, rate(k)))
            .collect()
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-12 * a.abs().max(b.abs()).max(1e-300)
    }

    #[test]
    fn a_rate_at_the_baseline_is_a_carry_with_no_excess() {
        let of = Inputs {
            rates: settled(98 * 24, 0, |_| 0.0000125),
            live: Some((ASOF - 30_000_000, 0.0000125)),
            bars: Vec::new(),
        };
        let rows = rows(&declared(), "BTC", ASOF, &of, &run()).unwrap();
        assert_eq!(rows.len(), 9);
        for window in ["24h", "7d", "30d"] {
            let row = found(&rows, &format!("carry_apr_{window}"));
            assert!(
                close(row.value.unwrap(), 0.1095),
                "{window}: {:?}",
                row.value
            );
        }
        assert!(found(&rows, "excess_apr_7d").value.unwrap().abs() < 1e-15);
        assert_eq!(found(&rows, "baseline_share_7d").value, Some(1.0));
        assert_eq!(found(&rows, "positive_share_7d").value, Some(1.0));
        assert!(close(found(&rows, "nowcast_apr").value.unwrap(), 0.1095));
        let z = found(&rows, "zscore_7d");
        assert_eq!(z.value, None);
        assert_eq!(z.absent.as_deref(), Some("the 90 daily means do not vary"));
        // 06:00 cuts the 90 days into 89 whole UTC days and two part days,
        // neither covered.
        assert_eq!(z.n_eff, Some(89.0));
        assert!(
            rows.iter()
                .all(|r| r.asof_micros == ASOF && r.model == "settled-funding")
        );
        assert_eq!(
            found(&rows, "carry_apr_7d").params,
            "{\"annualise\": 8760, \"baseline_hourly\": 1.25e-05, \"dex\": \"main\"}"
        );
    }

    #[test]
    fn a_stopped_walk_reads_as_one() {
        // Settled funding stops three days before the asof.
        let of = Inputs {
            rates: settled(95 * 24, 72, |_| 0.00002),
            live: Some((ASOF - 30_000_000, 0.00003)),
            bars: Vec::new(),
        };
        let rows = rows(&declared(), "BTC", ASOF, &of, &run()).unwrap();
        let day = found(&rows, "carry_apr_24h");
        assert_eq!(day.value, None);
        assert_eq!(
            day.absent.as_deref(),
            Some("settled funding covers 0 of 24 hours; the last settled hour is 2026-09-25T06:00")
        );
        assert_eq!(day.n_eff, Some(0.0));
        // 27 of 30 days settled: 90% covered.
        assert!(found(&rows, "carry_apr_30d").value.is_some());
        // 4 of 7 days is not: every figure of the week is absent for it.
        let week = found(&rows, "excess_apr_7d");
        assert!(
            week.absent
                .as_deref()
                .unwrap()
                .starts_with("settled funding covers 96 of 168 hours")
        );
        assert_eq!(found(&rows, "zscore_7d").absent, week.absent);
        assert_eq!(found(&rows, "zscore_7d").n_eff, None);
        assert_eq!(found(&rows, "carry_to_vol_7d").absent, week.absent);
        let nowcast = found(&rows, "nowcast_apr");
        assert!(close(nowcast.value.unwrap(), 0.00003 * 8760.0));
        let params: serde_json::Value = serde_json::from_str(&nowcast.params).unwrap();
        assert_eq!(params["received_micros"], ASOF - 30_000_000);
    }

    #[test]
    fn no_funding_on_the_tape_says_so() {
        let of = Inputs {
            live: Some((ASOF - 1, 0.00001)),
            ..Inputs::default()
        };
        let rows = rows(&declared(), "BTC", ASOF, &of, &run()).unwrap();
        assert_eq!(
            found(&rows, "carry_apr_7d").absent.as_deref(),
            Some(
                "settled funding covers 0 of 168 hours; the last settled hour is none on the tape"
            )
        );
    }

    #[test]
    fn each_dex_has_its_own_baseline() {
        let of = Inputs {
            rates: settled(98 * 24, 0, |_| 0.00000625),
            ..Inputs::default()
        };
        let gold = rows(&declared(), "GOLD", ASOF, &of, &run()).unwrap();
        assert!(found(&gold, "excess_apr_7d").value.unwrap().abs() < 1e-15);
        assert_eq!(
            found(&gold, "nowcast_apr").absent.as_deref(),
            Some("no live rate received in the hour before the asof")
        );
        let btc = rows(&declared(), "BTC", ASOF, &of, &run()).unwrap();
        assert!(close(
            found(&btc, "excess_apr_7d").value.unwrap(),
            (0.00000625 - 0.0000125) * 8760.0
        ));
    }

    #[test]
    fn the_week_is_judged_against_the_ninety_days_before_it() {
        // Daily means that vary before the week, a week above them.
        let of = Inputs {
            rates: settled(98 * 24, 0, |k| {
                if k < 168 {
                    0.00003
                } else {
                    0.00001 + 0.000001 * ((k / 24) % 5) as f64
                }
            }),
            ..Inputs::default()
        };
        let rows = rows(&declared(), "BTC", ASOF, &of, &run()).unwrap();
        let z = found(&rows, "zscore_7d");
        assert_eq!(z.n_eff, Some(89.0));
        assert!(z.value.unwrap() > 5.0, "{:?}", z.value);
        // Under 60 covered days there is no judgement.
        let short = Inputs {
            rates: settled(7 * 24 + 60 * 24, 0, |k| 0.00001 + 0.000001 * (k % 5) as f64),
            ..Inputs::default()
        };
        let rows = super::rows(&declared(), "BTC", ASOF, &short, &run()).unwrap();
        assert_eq!(
            found(&rows, "zscore_7d").absent.as_deref(),
            Some("59 covered days in the 90 before the week, under 60")
        );
    }

    #[test]
    fn carry_over_the_volatility_of_hourly_returns() {
        // 30 days of hourly bars alternating up and down 1%, one hole.
        let mut bars = Vec::new();
        let mut price = 100.0;
        for k in 0..(30 * 24) {
            if k == 100 {
                continue;
            }
            price *= if k % 2 == 0 { 1.01 } else { 1.0 / 1.01 };
            let ts = ASOF - (30 * 24 - k) * HOUR;
            bars.push(Bar {
                ts,
                close_ts: ts + HOUR,
                close: price,
            });
        }
        let returns: Vec<f64> = bars
            .windows(2)
            .filter(|p| p[0].close_ts == p[1].ts)
            .map(|p| (p[1].close / p[0].close).ln())
            .collect();
        assert_eq!(returns.len(), 30 * 24 - 3);
        let sigma = calc::std(&returns) * 8760f64.sqrt();
        let of = Inputs {
            rates: settled(98 * 24, 0, |_| 0.00002),
            live: None,
            bars,
        };
        let rows = rows(&declared(), "BTC", ASOF, &of, &run()).unwrap();
        let got = found(&rows, "carry_to_vol_7d");
        assert!(close(got.value.unwrap(), 0.00002 * 8760.0 / sigma));
        assert_eq!(got.n_eff, Some((30 * 24 - 3) as f64));
        // Too few returns, and it says how many.
        let few = Inputs {
            rates: settled(98 * 24, 0, |_| 0.00002),
            live: None,
            bars: of.bars[..400].to_vec(),
        };
        let rows = super::rows(&declared(), "BTC", ASOF, &few, &run()).unwrap();
        assert_eq!(
            found(&rows, "carry_to_vol_7d").absent.as_deref(),
            Some("398 hourly returns in 30 days, under 480")
        );
    }
}
