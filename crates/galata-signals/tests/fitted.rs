//! The fitted horizons' scenarios (`covariance-signals`,
//! `port-fitted-covariance-to-rust`), on hourly bars made here.
//!
//! The arithmetic is held to arch and galata-research in galata-quant at
//! 1e-12 (its `tests/fitted_equivalence.rs`); here, the rules around it:
//! which rows a close writes, Σ multiplied back by the next bar's factors,
//! a short joint sample, the same values from the same tape, and the
//! monitor's epoch.

use std::collections::BTreeMap;

use galata_quant::garch::{self, Dist, Model, Spec};
use galata_quant::seasonal::{self, Obs};
use galata_signals::bars::{self, Bar};
use galata_signals::declared::Fitted;
use galata_signals::fitted::{self, Critical};
use galata_signals::varcov::Run;

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
/// 2026-01-05, a Monday.
const T0: i64 = 20_458 * DAY;

/// A small, fixed generator: the same bars on every machine.
struct Lcg(u64);

impl Lcg {
    fn uniform(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 11) as f64 + 0.5) / 9_007_199_254_740_992.0
    }

    fn normal(&mut self) -> f64 {
        let (u, v) = (self.uniform(), self.uniform());
        (-2.0 * u.ln()).sqrt() * (2.0 * std::f64::consts::PI * v).cos()
    }
}

/// Hourly closes from `start` hours after T0 to `hours`: a GARCH(1,1) path
/// louder in the afternoon, correlated through a shared factor.
fn hourly(tickers: &[(&str, i64)], hours: i64) -> BTreeMap<String, Vec<Bar>> {
    let mut common = Lcg(7);
    let shared: Vec<f64> = (0..hours).map(|_| common.normal()).collect();
    let mut out = BTreeMap::new();
    for (k, (t, start)) in tickers.iter().enumerate() {
        let mut rng = Lcg(100 + k as u64);
        let mut price = 100.0 + k as f64;
        let mut s2: f64 = 1e-5;
        let mut e: f64 = 0.0;
        let mut bars = Vec::new();
        for hour in 0..hours {
            s2 = 2e-7 + 0.08 * e * e + 0.9 * s2;
            let cycle = 1.0 + 0.6 * (2.0 * std::f64::consts::PI * (hour % 24) as f64 / 24.0).sin();
            e = s2.sqrt() * (0.6 * shared[hour as usize] + 0.8 * rng.normal());
            if hour < *start {
                continue;
            }
            price *= (e * cycle).exp();
            bars.push(Bar {
                ts: T0 + hour * HOUR,
                close_ts: T0 + (hour + 1) * HOUR,
                close: price,
            });
        }
        out.insert(t.to_string(), bars);
    }
    out
}

fn horizon(deseasonalise: bool) -> Fitted {
    Fitted {
        name: "1h".into(),
        bars: "1h".into(),
        model: "garch".into(),
        dist: "t".into(),
        corr: "ccc".into(),
        deseasonalise,
        min_obs: 500,
        instruments: None,
        verdict: "planning/preregistered/fitted-rerun-in-rust.md".into(),
    }
}

fn run(at: i64) -> Run {
    Run {
        computed_micros: at,
        code: "galata-quant@test".into(),
    }
}

const HOURS: i64 = 60 * 24;

#[test]
fn an_hourly_close_writes_sigma_and_every_derived_and_regime_row() {
    let r = bars::log_returns(&hourly(&[("BTC", 0), ("ETH", 0), ("SOL", 0)], HOURS));
    let out = fitted::compute(
        &horizon(true),
        &r,
        None,
        &run(T0 + HOURS * HOUR),
        &mut Critical::default(),
    );
    let count = |s: &str, m: &str| {
        out.rows
            .iter()
            .filter(|r| r.signal == s && r.measure == m && r.value.is_some())
            .count()
    };
    assert_eq!(count("varcov", "covariance"), 6, "{}", out.said);
    assert_eq!(count("varcov", "correlation"), 3);
    assert_eq!(count("varcov", "correlation_target"), 3);
    assert_eq!(count("beta", "beta"), 2);
    assert_eq!(count("absorption", "covariance_ar"), 1);
    assert_eq!(count("surprise", "mahalanobis"), 1);
    assert_eq!(count("turbulence", "turbulence"), 1);
    assert_eq!(count("constancy", "engle_sheppard_p"), 1);
    assert_eq!(
        count("monitor", "wied_galeano_alarm")
            + out
                .rows
                .iter()
                .filter(|r| r.signal == "monitor" && r.absent.is_some())
                .count()
                .min(1),
        1
    );
    assert_eq!(
        count("tail", "var_99"),
        3,
        "a year is not needed: 1,439 residuals clear 1,000"
    );
    let asof = T0 + HOURS * HOUR;
    assert!(out.rows.iter().all(|r| r.asof_micros == asof));
    for r in out.rows.iter().filter(|r| r.signal == "varcov") {
        assert_eq!(r.model, "garch-t/ccc");
        assert!(r.fitted);
        assert_eq!(r.fitted_through_micros, Some(asof));
        assert_eq!(r.fit_from_micros, Some(T0 + HOUR), "the first return's bar");
        assert_eq!(
            r.params,
            "{\"a\": 0.0, \"b\": 0.0, \"deseasonalise\": true, \"dist\": \"t\"}"
        );
        assert_eq!(r.n_eff, Some(1439.0), "CCC rests on the whole window");
    }
    // Under CCC the correlation the fit reverts to is its correlation.
    for r in out
        .rows
        .iter()
        .filter(|r| r.measure == "correlation_target")
    {
        let rho = out
            .rows
            .iter()
            .find(|c| {
                c.measure == "correlation" && c.ticker_i == r.ticker_i && c.ticker_j == r.ticker_j
            })
            .unwrap();
        assert!((rho.value.unwrap() - r.value.unwrap()).abs() < 1e-12);
    }
    assert!(
        out.rows
            .iter()
            .all(|r| r.value.is_some() != r.absent.is_some())
    );
}

#[test]
fn deseasonalised_sigma_is_the_forecast_times_the_next_bars_factors() {
    let r = bars::log_returns(&hourly(&[("BTC", 0), ("ETH", 0)], HOURS));
    let asof = T0 + HOURS * HOUR;
    let w = fitted::walk(&horizon(true), &r, asof).unwrap();
    // The factors fitted through the asof, as the walk fits them.
    let present = r.present();
    let names = vec!["BTC".to_string(), "ETH".to_string()];
    let obs: Vec<Obs> = (0..present.ts.len())
        .map(|k| Obs {
            ticker: names.iter().position(|n| *n == present.ticker[k]).unwrap(),
            ts: present.ts[k],
            close_ts: present.close_ts[k],
            value: present.value[k].unwrap(),
        })
        .collect();
    let start = present.ts.iter().copied().min().unwrap();
    let factors = seasonal::hour_of_day(&obs, &names, start, asof).unwrap();
    for k in 0..2 {
        let f = factors.target(k, asof).unwrap();
        let next = w.fits[k].at.forecast / 1e4;
        assert!((w.sigma[(k, k)] - next * f * f).abs() <= 1e-14 * w.sigma[(k, k)]);
    }
    // The next bar opens at 00:00 UTC: its factor is the midnight hour's, not the last bar's.
    assert_ne!(
        factors.target(0, asof).unwrap(),
        factors.target(0, asof - HOUR).unwrap()
    );
    // Undeseasonalised, the same fit is not multiplied back.
    let plain = fitted::walk(&horizon(false), &r, asof).unwrap();
    let spec = Spec {
        model: Model::Garch,
        dist: Dist::StudentsT,
    };
    let y: Vec<f64> = present
        .ticker
        .iter()
        .zip(&present.value)
        .filter(|(t, _)| *t == "BTC")
        .map(|(_, v)| v.unwrap() * 100.0)
        .collect();
    let fit = garch::fit(spec, &y, 2).unwrap();
    // √d · 1 · √d: d to an ulp or two.
    let d = fit.at.forecast / 1e4;
    assert!((plain.sigma[(0, 0)] - d).abs() <= 4.0 * f64::EPSILON * d);
}

#[test]
fn a_short_joint_sample_is_absent_with_the_walks_reason() {
    // SOL listed 400 hours before the last close: 399 joint returns.
    let r = bars::log_returns(&hourly(
        &[("BTC", 0), ("ETH", 0), ("SOL", HOURS - 400)],
        HOURS,
    ));
    let out = fitted::compute(
        &horizon(false),
        &r,
        None,
        &run(T0 + HOURS * HOUR),
        &mut Critical::default(),
    );
    let reason = "the first refit's window holds 399 joint returns, under min_obs=500: the sample starts at SOL's first return";
    for r in out.rows.iter().filter(|r| r.signal != "turbulence") {
        assert_eq!(
            r.absent.as_deref(),
            Some(reason),
            "{} {}",
            r.signal,
            r.measure
        );
        assert_eq!(
            r.params,
            "{\"a\": null, \"b\": null, \"deseasonalise\": false, \"dist\": \"t\"}"
        );
    }
    let signals: std::collections::BTreeSet<&str> =
        out.rows.iter().map(|r| r.signal.as_str()).collect();
    for s in [
        "varcov",
        "beta",
        "absorption",
        "surprise",
        "constancy",
        "monitor",
        "tail",
        "turbulence",
    ] {
        assert!(signals.contains(s), "{s} is written, absent or not");
    }
    assert!(
        out.rows
            .iter()
            .filter(|r| r.signal == "turbulence")
            .all(|r| r.value.is_some()),
        "turbulence needs no model"
    );
}

#[test]
fn the_same_tape_gives_the_same_values() {
    let r = bars::log_returns(&hourly(&[("BTC", 0), ("ETH", 0), ("SOL", 0)], HOURS));
    let at = T0 + HOURS * HOUR;
    let a = fitted::compute(&horizon(true), &r, None, &run(at), &mut Critical::default());
    let b = fitted::compute(
        &horizon(true),
        &r.clone(),
        None,
        &run(at),
        &mut Critical::default(),
    );
    assert_eq!(a.rows.len(), b.rows.len());
    for (x, y) in a.rows.iter().zip(&b.rows) {
        assert_eq!(
            x.value.map(f64::to_bits),
            y.value.map(f64::to_bits),
            "{} {}",
            x.signal,
            x.measure
        );
        assert_eq!(x.params, y.params);
    }
}

#[test]
fn within_an_epoch_the_monitor_keeps_its_baseline_and_its_ratio_only_grows() {
    // 1h epochs are 30 days from 1970-01-01. Two closes in the same epoch.
    let r = bars::log_returns(&hourly(&[("BTC", 0), ("ETH", 0)], 90 * 24));
    let epoch = 30 * DAY;
    let late = (T0 + 90 * 24 * HOUR).div_euclid(HOUR) * HOUR;
    let early = late - 5 * HOUR;
    assert_eq!(
        late.div_euclid(epoch),
        early.div_euclid(epoch),
        "the two closes share an epoch"
    );
    let mut critical = Critical::default();
    let at = |close: i64, critical: &mut Critical| {
        let out = fitted::compute(
            &horizon(false),
            &r.through(close),
            None,
            &run(close),
            critical,
        );
        out.rows
            .iter()
            .find(|r| {
                r.signal == "monitor" && r.measure == "wied_galeano_ratio" && r.ticker_i == "*"
            })
            .unwrap()
            .clone()
    };
    let (a, b) = (at(early, &mut critical), at(late, &mut critical));
    let field = |row: &galata_signals::rows::Row, key: &str| -> String {
        let v: serde_json::Value = serde_json::from_str(&row.params).unwrap();
        v[key].to_string()
    };
    assert_eq!(field(&a, "epoch_start"), field(&b, "epoch_start"));
    assert_eq!(field(&a, "m"), field(&b, "m"), "the same baseline");
    assert_eq!(field(&a, "critical"), field(&b, "critical"));
    assert!(
        b.value.unwrap() >= a.value.unwrap(),
        "a running maximum: an alarm raised stays raised"
    );
}
