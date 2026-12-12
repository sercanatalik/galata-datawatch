//! `basis`: where each perp trades against its oracle, hour by hour (Tier 16).
//!
//! From the tape's marks (`activeAssetCtx`, about one a second) for the hour
//! that closed, per instrument:
//!
//! - the venue's **premium**, time-weighted: each sample weighs as long as it
//!   stood, winsorised at the hour's 1st and 99th percentiles, the way the
//!   venue averages its own 5 s samples into the hour's funding. On the main
//!   dex it is the impact-price premium *before* the funding clamp, so it
//!   moves where funding cannot (Hyperliquid docs, Funding). The
//!   time-weighted median beside it: a mean far from the median is a spike or
//!   a thin book;
//! - **mark against oracle**, time-weighted, in bps: the mark is a median of
//!   the venue's book, its EMA and external perps (docs, Robust price
//!   indices);
//! - **open interest**: its log change over the hour and its dollar size at
//!   the hour's end, since a premium that widens while open interest grows is
//!   crowding (Schmeling, Schrimpf and Todorov, Crypto Carry);
//! - a robust z of the premium against this signal's own stored 30 days
//!   (median and MAD), whichever writer stored them. On the xyz dex outside
//!   its underlying's hours the oracle chases the venue's own book
//!   (trade.xyz, oracle price), so its premium is pulled to zero by
//!   construction: an xyz hour stores `external_share`, the share of it in
//!   the Globex session ([`crate::sessions`]), and its z is taken only for an
//!   hour wholly external, against the stored hours that were too.
//!
//! An hour with under 48 minutes covered by samples has no figure.
//!
//! One figure here has a reason the Python calculator never wrote: an hour
//! past the closures file's end has no session, so `external_share` and the
//! z are absent, naming the file's end.

use std::collections::BTreeMap;
use std::path::Path;

use galata_quant::robust;

use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::declared::Carry;
use crate::marks;
use crate::rows::Row;
use crate::sessions::{self, Closures};
use crate::store;

/// The signal's name.
pub const SIGNAL: &str = "basis";
const HORIZON: &str = "1h";
const HOUR: i64 = 3_600_000_000;
const MINUTE: i64 = 60_000_000;
const MIN_COVERED: i64 = 48 * MINUTE;
const Z_DAYS: i64 = 30;
const Z_MIN: usize = 72;
/// A sample stands until the next, but no longer than this: a capture outage
/// is not a price that stood.
const MAX_STAND: i64 = 30_000_000;

/// One mark print, as received.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    /// Its receipt.
    pub t: i64,
    pub mark: Option<f64>,
    pub oracle: Option<f64>,
    pub premium: Option<f64>,
    pub open_interest: Option<f64>,
}

/// A sample with the time it stood within the hour.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Stood {
    pub mark: f64,
    pub oracle: f64,
    pub premium: f64,
    pub open_interest: Option<f64>,
    /// Microseconds stood, above zero.
    pub w: i64,
}

/// Each whole sample with the time it stood within `[lo, hi)`: to the next
/// sample, capped, one before `lo` counting from `lo`. A sample without a
/// mark, an oracle above zero or a premium is not one.
pub fn stood(samples: &[Sample], lo: i64, hi: i64) -> Vec<Stood> {
    let mut whole: Vec<(i64, Stood)> = samples
        .iter()
        .filter_map(|s| {
            let (mark, oracle, premium) = (s.mark?, s.oracle?, s.premium?);
            (oracle > 0.0).then_some((
                s.t,
                Stood {
                    mark,
                    oracle,
                    premium,
                    open_interest: s.open_interest,
                    w: 0,
                },
            ))
        })
        .collect();
    whole.sort_by_key(|(t, _)| *t);
    let mut out = Vec::with_capacity(whole.len());
    for k in 0..whole.len() {
        let (t, mut sample) = whole[k];
        let next = whole.get(k + 1).map_or(hi, |(next, _)| *next);
        let until = next.min(t + MAX_STAND);
        sample.w = until.clamp(lo, hi) - t.clamp(lo, hi);
        if sample.w > 0 {
            out.push(sample);
        }
    }
    out
}

/// The hour that closed, if no basis for it is stored yet.
pub fn compute(declared: &Carry, tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole period on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, HOUR, &["marks"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "basis: nothing new since {}",
            calc::minute(stored.unwrap_or_default())
        )));
    };
    let lo = asof - HOUR;
    // The sample standing when the hour opened came before it: read back as
    // far as one may stand.
    let mut samples: BTreeMap<String, Vec<Sample>> = BTreeMap::new();
    marks::received(tape, None, lo - MAX_STAND, asof, |print| {
        samples
            .entry(print.ticker.to_string())
            .or_default()
            .push(Sample {
                t: print.recv,
                mark: print.mark,
                oracle: print.oracle,
                premium: print.premium,
                open_interest: print.open_interest,
            });
    })?;
    let mut past: BTreeMap<String, Vec<(i64, Option<f64>)>> = BTreeMap::new();
    for row in store::history(
        tape,
        SIGNAL,
        &["premium_twa_bps"],
        asof - Z_DAYS * 24 * HOUR,
        asof,
    )? {
        past.entry(row.ticker)
            .or_default()
            .push((row.asof, row.value));
    }
    let closed = Closures::built_in();
    let mut out = Outcome::default();
    for (ticker, samples) in &samples {
        let past = past.get(ticker).map_or(&[][..], Vec::as_slice);
        out.rows.extend(rows(
            declared.dex(ticker),
            ticker,
            asof,
            samples,
            past,
            closed,
            run,
        ));
    }
    out.said.push(format!(
        "basis: {} instruments for the hour to {}",
        samples.len(),
        calc::minute(asof)
    ));
    Ok(out)
}

/// One instrument's rows for the hour to `asof`: `samples` as received from
/// `MAX_STAND` before the hour, `past` its stored premiums by asof.
pub fn rows(
    dex: &str,
    ticker: &str,
    asof: i64,
    samples: &[Sample],
    past: &[(i64, Option<f64>)],
    closed: &Closures,
    run: &Run,
) -> Vec<Row> {
    let lo = asof - HOUR;
    let params = J::Map(vec![
        ("dex", J::text(dex)),
        ("min_covered_minutes", J::Int(48)),
        ("winsorise", J::List(vec![J::Float(0.01), J::Float(0.99)])),
        ("z_days", J::Int(Z_DAYS)),
        ("z_min", J::Int(Z_MIN as i64)),
        ("max_stand_s", J::Int(MAX_STAND / 1_000_000)),
    ]);
    let mut sheet = Sheet::new(run, HORIZON, ticker, asof, "time-weighted-marks", &params);

    let s = stood(samples, lo, asof);
    let covered: i64 = s.iter().map(|x| x.w).sum();
    let mut twa = None;
    if covered < MIN_COVERED {
        let why = format!("marks cover {} of 60 minutes, under 48", covered / MINUTE);
        sheet.absent(
            &[
                "premium_twa_bps",
                "premium_median_bps",
                "mark_oracle_bps",
                "open_interest_log_change",
                "open_interest_usd",
            ],
            &why,
            None,
        );
    } else {
        let n = Some(s.len() as f64);
        let w: Vec<i64> = s.iter().map(|x| x.w).collect();
        let p: Vec<f64> = s.iter().map(|x| x.premium * 1e4).collect();
        twa = robust::winsorised_mean(&p, &w, 0.01, 0.99);
        sheet.put("premium_twa_bps", twa, None, n);
        sheet.put(
            "premium_median_bps",
            robust::share_quantile(&p, &w, 0.5),
            None,
            n,
        );
        let gap: Vec<f64> = s
            .iter()
            .map(|x| (x.mark - x.oracle) / x.oracle * 1e4)
            .collect();
        sheet.put(
            "mark_oracle_bps",
            Some(robust::weighted_mean(&gap, &w)),
            None,
            n,
        );
        let oi: Vec<(f64, f64)> = s
            .iter()
            .filter_map(|x| {
                x.open_interest
                    .filter(|oi| *oi > 0.0)
                    .map(|oi| (oi, x.mark))
            })
            .collect();
        match (oi.first(), oi.last()) {
            (Some(first), Some(last)) if oi.len() >= 2 => {
                let n = Some(oi.len() as f64);
                sheet.put(
                    "open_interest_log_change",
                    Some((last.0 / first.0).ln()),
                    None,
                    n,
                );
                sheet.put("open_interest_usd", Some(last.0 * last.1), None, n);
            }
            _ => sheet.absent(
                &["open_interest_log_change", "open_interest_usd"],
                "under two open-interest samples in the hour",
                None,
            ),
        }
    }

    let mut values: Vec<f64> = Vec::new();
    if dex == "main" {
        values.extend(past.iter().filter_map(|(_, value)| *value));
    } else {
        let share = match sessions::external_share(lo, asof, closed) {
            Ok(share) => share,
            Err(why) => {
                sheet.put("external_share", None, Some(&why), Some(60.0));
                sheet.put("premium_z_30d", None, Some(&why), None);
                return sheet.rows;
            }
        };
        sheet.put("external_share", Some(share), None, Some(60.0));
        if share < 1.0 {
            sheet.put(
                "premium_z_30d",
                None,
                Some(&format!(
                    "{:.0}% of the hour in the external session: in the internal one the oracle follows the {dex} dex's own book",
                    share * 100.0
                )),
                None,
            );
            return sheet.rows;
        }
        // A stored hour's session follows from its asof alone, so hours
        // stored before the share was are compared too.
        for (at, value) in past {
            match sessions::external_share(at - HOUR, *at, closed) {
                Ok(share) if share >= 1.0 => values.extend(*value),
                Ok(_) => {}
                Err(why) => {
                    sheet.put("premium_z_30d", None, Some(&why), None);
                    return sheet.rows;
                }
            }
        }
    }
    match twa {
        None => sheet.put("premium_z_30d", None, Some("no premium this hour"), None),
        Some(_) if values.len() < Z_MIN => sheet.put(
            "premium_z_30d",
            None,
            Some(&format!(
                "{} stored hours in the {Z_DAYS} days before, under {Z_MIN}",
                values.len()
            )),
            None,
        ),
        Some(twa) => sheet.put(
            "premium_z_30d",
            robust::robust_z(twa, &values),
            Some("the stored premiums do not vary"),
            Some(values.len() as f64),
        ),
    }
    sheet.rows
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-02 15:00 UTC: a Wednesday morning in New York, in session.
    const ASOF: i64 = 1_796_223_600_000_000;
    const SECOND: i64 = 1_000_000;

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + 15 * MINUTE,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    fn sample(t: i64, premium: f64, mark: f64, oi: f64) -> Sample {
        Sample {
            t,
            mark: Some(mark),
            oracle: Some(100.0),
            premium: Some(premium),
            open_interest: Some(oi),
        }
    }

    /// One sample a second through the hour.
    fn every_second(premium: impl Fn(i64) -> f64, oi: impl Fn(i64) -> f64) -> Vec<Sample> {
        (0..3600)
            .map(|s| sample(ASOF - HOUR + s * SECOND, premium(s), 100.0, oi(s)))
            .collect()
    }

    fn got(dex: &str, samples: &[Sample], past: &[(i64, Option<f64>)]) -> Vec<Row> {
        rows(
            dex,
            "BTC",
            ASOF,
            samples,
            past,
            Closures::built_in(),
            &run(),
        )
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    fn near(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn a_premium_that_stood_longer_weighs_more() {
        // 1 bp for the first 45 minutes, 5 bp for the last 15, one sample every 10 s.
        let samples: Vec<Sample> = (0..360)
            .map(|k| {
                let premium = if k < 270 { 0.0001 } else { 0.0005 };
                sample(ASOF - HOUR + k * 10 * SECOND, premium, 100.0, 1000.0)
            })
            .collect();
        let rows = got("main", &samples, &[]);
        assert!(near(found(&rows, "premium_twa_bps").value.unwrap(), 2.0));
        assert!(near(found(&rows, "premium_median_bps").value.unwrap(), 1.0));
        assert_eq!(found(&rows, "premium_twa_bps").n_eff, Some(360.0));
        assert_eq!(
            found(&rows, "premium_twa_bps").params,
            "{\"dex\": \"main\", \"max_stand_s\": 30, \"min_covered_minutes\": 48, \"winsorise\": [0.01, 0.99], \"z_days\": 30, \"z_min\": 72}"
        );
        // The main dex states no session.
        assert!(rows.iter().all(|r| r.measure != "external_share"));
    }

    #[test]
    fn a_spike_of_a_second_is_winsorised() {
        let samples = every_second(|s| if s == 1800 { 0.05 } else { 0.0001 }, |_| 1000.0);
        let rows = got("main", &samples, &[]);
        assert!(near(found(&rows, "premium_twa_bps").value.unwrap(), 1.0));
    }

    #[test]
    fn a_mark_against_its_oracle_is_in_bps() {
        let samples: Vec<Sample> = (0..3600)
            .map(|s| sample(ASOF - HOUR + s * SECOND, 0.0001, 100.05, 1000.0))
            .collect();
        let rows = got("main", &samples, &[]);
        assert!(near(found(&rows, "mark_oracle_bps").value.unwrap(), 5.0));
    }

    #[test]
    fn the_open_interest_is_its_change_and_its_dollars() {
        let samples = every_second(|_| 0.0001, |s| 1000.0 + s as f64 / 3599.0 * 100.0);
        let rows = got("main", &samples, &[]);
        assert!(near(
            found(&rows, "open_interest_log_change").value.unwrap(),
            (1100.0f64 / 1000.0).ln()
        ));
        assert!(near(
            found(&rows, "open_interest_usd").value.unwrap(),
            110_000.0
        ));
        // No open interest printed: the premium still has its figures.
        let bare: Vec<Sample> = samples
            .iter()
            .map(|s| Sample {
                open_interest: None,
                ..*s
            })
            .collect();
        let rows = got("main", &bare, &[]);
        assert!(found(&rows, "premium_twa_bps").value.is_some());
        assert_eq!(
            found(&rows, "open_interest_usd").absent.as_deref(),
            Some("under two open-interest samples in the hour")
        );
    }

    #[test]
    fn an_outage_is_not_a_price_that_stood() {
        // Samples through the first 40 minutes, then nothing: the last stands 30 s.
        let samples: Vec<Sample> = (0..2400)
            .map(|s| sample(ASOF - HOUR + s * SECOND, 0.0001, 100.0, 1000.0))
            .collect();
        let rows = got("main", &samples, &[]);
        let twa = found(&rows, "premium_twa_bps");
        assert_eq!(twa.value, None);
        assert_eq!(
            twa.absent.as_deref(),
            Some("marks cover 40 of 60 minutes, under 48")
        );
        assert_eq!(
            found(&rows, "premium_z_30d").absent.as_deref(),
            Some("no premium this hour")
        );
        assert_eq!(rows.len(), 6);
    }

    #[test]
    fn a_sample_before_the_hour_counts_from_its_open() {
        let stood = stood(
            &[
                sample(ASOF - HOUR - 10 * SECOND, 0.0001, 100.0, 1.0),
                sample(ASOF - HOUR + 5 * SECOND, 0.0002, 100.0, 1.0),
                sample(ASOF - 2 * SECOND, 0.0003, 100.0, 1.0),
            ],
            ASOF - HOUR,
            ASOF,
        );
        let w: Vec<i64> = stood.iter().map(|s| s.w).collect();
        assert_eq!(w, [5 * SECOND, 30 * SECOND, 2 * SECOND]);
    }

    #[test]
    fn the_z_needs_its_own_history() {
        let samples = every_second(|_| 0.0003, |_| 1000.0);
        let few: Vec<(i64, Option<f64>)> = (1..=71).map(|k| (ASOF - k * HOUR, Some(1.0))).collect();
        assert_eq!(
            found(&got("main", &samples, &few), "premium_z_30d")
                .absent
                .as_deref(),
            Some("71 stored hours in the 30 days before, under 72")
        );
        // Stored premiums of 1 and 2 bp alternating: median 1.5, MAD 0.5.
        let mut past: Vec<(i64, Option<f64>)> = (1..=100)
            .map(|k| (ASOF - k * HOUR, Some(1.0 + (k % 2) as f64)))
            .collect();
        past.push((ASOF - 101 * HOUR, None));
        let rows = got("main", &samples, &past);
        let z = found(&rows, "premium_z_30d");
        assert!(near(z.value.unwrap(), (3.0 - 1.5) / (1.4826 * 0.5)));
        assert_eq!(z.n_eff, Some(100.0));
        let flat: Vec<(i64, Option<f64>)> =
            (1..=100).map(|k| (ASOF - k * HOUR, Some(1.0))).collect();
        assert_eq!(
            found(&got("main", &samples, &flat), "premium_z_30d")
                .absent
                .as_deref(),
            Some("the stored premiums do not vary")
        );
    }

    #[test]
    fn an_xyz_hour_is_compared_only_with_wholly_external_hours() {
        let samples = every_second(|_| 0.0003, |_| 1000.0);
        // 200 stored hours back from the asof cross a weekend and daily breaks.
        let past: Vec<(i64, Option<f64>)> = (1..=200)
            .map(|k| (ASOF - k * HOUR, Some(1.0 + (k % 2) as f64)))
            .collect();
        let external = past
            .iter()
            .filter(|(at, _)| {
                sessions::external_share(at - HOUR, *at, Closures::built_in()) == Ok(1.0)
            })
            .count();
        assert!(external > 72 && external < 200, "{external}");
        let rows = got("xyz", &samples, &past);
        let share = found(&rows, "external_share");
        assert_eq!((share.value, share.n_eff), (Some(1.0), Some(60.0)));
        assert_eq!(found(&rows, "premium_z_30d").n_eff, Some(external as f64));
    }

    #[test]
    fn an_xyz_hour_in_the_daily_break_has_no_z() {
        // The hour to 23:00 UTC on a Tuesday is 17:00 to 18:00 in New York.
        let asof = ASOF - 16 * HOUR;
        let samples: Vec<Sample> = (0..3600)
            .map(|s| sample(asof - HOUR + s * SECOND, 0.0003, 100.0, 1000.0))
            .collect();
        let rows = rows(
            "xyz",
            "GOLD",
            asof,
            &samples,
            &[],
            Closures::built_in(),
            &run(),
        );
        assert_eq!(found(&rows, "external_share").value, Some(0.0));
        assert_eq!(
            found(&rows, "premium_z_30d").absent.as_deref(),
            Some(
                "0% of the hour in the external session: in the internal one the oracle follows the xyz dex's own book"
            )
        );
        assert!(found(&rows, "premium_twa_bps").value.is_some());
    }

    #[test]
    fn an_hour_past_the_closures_end_has_no_session() {
        let short = Closures::read(
            "calendar = \"CMES\"\ngenerator = \"a test\"\nfirst = \"2025-01-01\"\nlast = \"2026-11-30\"\nclosures = []\n",
        )
        .unwrap();
        let samples = every_second(|_| 0.0003, |_| 1000.0);
        let rows = rows("xyz", "GOLD", ASOF, &samples, &[], &short, &run());
        let share = found(&rows, "external_share");
        assert_eq!(share.value, None);
        assert!(
            share.absent.as_deref().unwrap().contains("2026-11-30"),
            "{:?}",
            share.absent
        );
        assert_eq!(found(&rows, "premium_z_30d").absent, share.absent);
        // What needs no session is still computed.
        assert!(found(&rows, "premium_twa_bps").value.is_some());
    }
}
