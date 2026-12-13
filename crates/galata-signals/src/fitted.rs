//! **`varcov`'s fitted horizons** (5m, 1h, 4h): Σ from a GARCH-family
//! margin per instrument and a correlation step, refitted at every run, and
//! what is read from it, as `py/signals/varcov.py` writes them
//! (`port-fitted-covariance-to-rust`).
//!
//! Per horizon, from its long log returns:
//!
//! 1. The joint sample of the returns as they are, and the cursor, as an
//!    EWMA horizon's (`varcov`): nothing new, or a close the joint sample
//!    does not reach written absent.
//! 2. The walk at the last close (`gr.models.corr.walk_forward` with one
//!    origin there, h = 1): with `deseasonalise`, hour-of-day factors fitted
//!    through the close and the returns divided by them; the joint sample of
//!    what remains; under `min_obs` refused. Each instrument's margin is
//!    fitted on all of it (× 100, as arch is given returns), its z filtered,
//!    its next variance forecast; CCC or DCC on the z's; Σ of the next bar,
//!    times the next bar's factors.
//! 3. Present: `covariance` for i ≤ j, `correlation` and
//!    `correlation_target` (R̄) for i < j.
//! 4. From Σ, as the EWMA horizons: beta and idiosyncratic share to BTC,
//!    absorption, the last bar's surprise against Σ from a second walk at
//!    the previous close, the turbulence.
//! 5. From the walk's own fit (the in-sample margins `py/signals` fits again
//!    are the same fit): `constancy` (Engle and Sheppard over the last 30
//!    days), `monitor` (Wied and Galeano over calendar epochs), and each
//!    instrument's `tail` (FHS VaR and ES at its next-bar σ).
//!
//! A refusal at the walk writes every row absent with its reason, the
//! turbulence still written.

use std::collections::BTreeMap;

use galata_quant::garch::{self, Dist, Model, Spec};
use galata_quant::seasonal::{self, Obs};
use galata_quant::{corr, ewma, joint, matrix, regime};
use nalgebra::DMatrix;

use crate::VARCOV;
use crate::bars::Returns;
use crate::calc::J;
use crate::declared::{Fitted, width};
use crate::rows::Row;
use crate::varcov::{EVERYONE, Outcome, REFERENCE, Run};

/// Returns are fitted × 100, as `gr.models` gives them to arch.
const SCALE: f64 = 100.0;
const DAY_US: i64 = 86_400_000_000;
const SURPRISE: [&str; 4] = [
    "mahalanobis",
    "chi2_percentile",
    "magnitude_surprise",
    "correlation_surprise",
];
/// The constancy test's trailing window, in days of the horizon's bars, and its lags.
const CONSTANCY_DAYS: i64 = 30;
const CONSTANCY_LAGS: usize = 5;
const CONSTANCY: [&str; 2] = ["engle_sheppard_stat", "engle_sheppard_p"];
/// The monitor's epochs, in days, per horizon; its size, γ and span.
const MONITOR_ALPHA: f64 = 0.05;
const MONITOR_GAMMA: f64 = 0.25;
const MONITOR_T: f64 = 1.5;
const MONITOR: [&str; 2] = ["wied_galeano_ratio", "wied_galeano_alarm"];
/// The critical value's simulation: research's paths, points and seed.
const CRITICAL_PATHS: usize = 20_000;
const CRITICAL_POINTS: usize = 10_000;
/// FHS: a year of residuals, and at least 1,000.
const TAIL_YEAR_DAYS: i64 = 365;
const TAIL_MIN: usize = 1000;
const TAIL: [&str; 5] = ["sigma_next", "var_99", "var_975", "es_975", "es_to_var"];

fn monitor_epoch_days(name: &str) -> Option<i64> {
    match name {
        "5m" => Some(7),
        "1h" => Some(30),
        "4h" => Some(90),
        _ => None,
    }
}

fn spec(hz: &Fitted) -> Spec {
    Spec {
        model: if hz.model == "gjr" {
            Model::Gjr
        } else {
            Model::Garch
        },
        dist: if hz.dist == "t" {
            Dist::StudentsT
        } else {
            Dist::Normal
        },
    }
}

/// The monitor's critical values, by the number of pairs: simulated once a
/// run and shared by its horizons.
#[derive(Debug, Default)]
pub struct Critical {
    by_pairs: BTreeMap<usize, f64>,
}

impl Critical {
    fn at(&mut self, pairs: usize) -> Result<f64, String> {
        if let Some(c) = self.by_pairs.get(&pairs) {
            return Ok(*c);
        }
        let c = regime::monitor_critical(
            MONITOR_ALPHA / pairs as f64,
            MONITOR_T,
            MONITOR_GAMMA,
            CRITICAL_PATHS,
            CRITICAL_POINTS,
            0,
        )
        .map_err(|e| e.reason)?;
        self.by_pairs.insert(pairs, c);
        Ok(c)
    }
}

/// One walk at a close: what step 2 of the module's description gives.
#[derive(Debug, Clone)]
pub struct Walk {
    /// The instruments, sorted.
    pub tickers: Vec<String>,
    /// The close the walk was made at.
    pub close: i64,
    /// The first joint return's bar open: the fit's start.
    pub fit_from: i64,
    /// Whether the last joint return followed a dropped bar.
    pub after_gap: bool,
    /// The correlation step's (a, b): 0 and 0 under CCC.
    pub a: f64,
    /// See `a`.
    pub b: f64,
    /// The effective sample of the correlation.
    pub n_eff: f64,
    /// Σ of the bar after the close.
    pub sigma: DMatrix<f64>,
    /// R̄, the correlation the fit reverts to.
    pub rbar: DMatrix<f64>,
    /// Q̄, the correlation step's target.
    pub qbar: DMatrix<f64>,
    /// Each instrument's fit, in `tickers` order.
    pub fits: Vec<garch::Fit>,
    /// The closes of the joint returns fitted, in order.
    pub closes: Vec<i64>,
}

/// The walk at `close` over `returns` (nulls included; they are dropped).
pub fn walk(hz: &Fitted, returns: &Returns, close: i64) -> Result<Walk, String> {
    let present = returns.present();
    let mut names: Vec<String> = present.ticker.clone();
    names.sort();
    names.dedup();
    let index = |t: &String| names.binary_search(t).expect("named");
    let obs: Vec<Obs> = (0..present.ts.len())
        .map(|k| Obs {
            ticker: index(&present.ticker[k]),
            ts: present.ts[k],
            close_ts: present.close_ts[k],
            value: present.value[k].expect("present"),
        })
        .collect();
    let factors = if hz.deseasonalise {
        let start = present.ts.iter().copied().min().unwrap_or(close);
        Some(seasonal::hour_of_day(&obs, &names, start, close).map_err(|e| e.reason)?)
    } else {
        None
    };
    let values: Vec<f64> = match &factors {
        Some(f) => f.deseasonalise(&obs, &names).map_err(|e| e.reason)?,
        None => obs.iter().map(|o| o.value).collect(),
    };
    let j = joint::joint(
        &present.ticker,
        &present.ts,
        &present.close_ts,
        &values.iter().map(|v| Some(*v)).collect::<Vec<_>>(),
    )
    .map_err(|e| e.reason)?;
    let Some(first) = j.close_ts.iter().position(|c| *c >= close) else {
        return Err(format!(
            "joint: the split {} is after the last bar's close",
            crate::calc::spoken(close)
        ));
    };
    let n = first + 1;
    if n < hz.min_obs {
        return Err(format!(
            "the first refit's window holds {n} joint returns, under min_obs={}: the sample starts at {}'s first return",
            hz.min_obs, j.youngest
        ));
    }
    let spec = spec(hz);
    let width = j.width();
    let mut fits = Vec::with_capacity(width);
    let mut z = DMatrix::<f64>::zeros(n, width);
    let mut d = Vec::with_capacity(width);
    for k in 0..width {
        let y: Vec<f64> = (0..n).map(|r| j.row(r)[k] * SCALE).collect();
        let fit = garch::fit(spec, &y, 2).map_err(|e| format!("{}: {}", j.tickers[k], e.reason))?;
        for r in 0..n {
            z[(r, k)] = fit.at.z[r];
        }
        d.push(fit.at.forecast / (SCALE * SCALE));
        fits.push(fit);
    }
    let (a, b, qbar) = if hz.corr == "dcc" {
        let fit = corr::dcc(&z).map_err(|e| e.reason)?;
        (fit.a, fit.b, fit.qbar)
    } else {
        (0.0, 0.0, corr::ccc(&z).map_err(|e| e.reason)?.qbar)
    };
    let path = corr::dcc_path(&z, a, b, &qbar);
    let rbar = corr::normalise(&qbar);
    let r1 = path.last().expect("a path past its first row");
    // R at h = 1: R̄ + (a + b)⁰ (R₁ − R̄).
    let rh = DMatrix::from_fn(width, width, |i, jj| {
        rbar[(i, jj)] + 1.0 * (r1[(i, jj)] - rbar[(i, jj)])
    });
    let target: Option<Vec<f64>> = match &factors {
        Some(f) => Some(
            j.tickers
                .iter()
                .map(|t| f.target(index(t), j.close_ts[first]))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.reason)?,
        ),
        None => None,
    };
    let sigma = corr::sigma(&d, &rh, target.as_deref());
    let n_eff = if hz.corr == "dcc" {
        ewma::n_eff(b, Some(n as f64)).map_err(|e| e.reason)?
    } else {
        n as f64
    };
    Ok(Walk {
        tickers: j.tickers.clone(),
        close: j.close_ts[first],
        fit_from: j.ts[0],
        after_gap: j.after_gap[first],
        a,
        b,
        n_eff,
        sigma,
        rbar,
        qbar,
        fits,
        closes: j.close_ts[..n].to_vec(),
    })
}

/// `{"a": …, "b": …, "deseasonalise": …, "dist": …}`, as `py/signals`' `_params`.
fn params(hz: &Fitted, ab: Option<(f64, f64)>) -> Vec<(&'static str, J)> {
    vec![
        ("a", J::float(ab.map(|p| p.0))),
        ("b", J::float(ab.map(|p| p.1))),
        ("dist", J::text(&hz.dist)),
        ("deseasonalise", J::Bool(hz.deseasonalise)),
    ]
}

struct Base<'a> {
    hz: &'a Fitted,
    run: &'a Run,
    asof: i64,
}

impl Base<'_> {
    #[allow(clippy::too_many_arguments)]
    fn row(
        &self,
        signal: &str,
        measure: &str,
        i: &str,
        j: Option<&str>,
        value: Result<f64, String>,
        target: i64,
        params: &[(&'static str, J)],
        span: (Option<i64>, Option<i64>),
    ) -> Row {
        let (value, absent) = match value {
            Ok(v) => (Some(v), None),
            Err(why) => (None, Some(why)),
        };
        Row {
            signal: signal.to_string(),
            horizon: self.hz.name.clone(),
            measure: measure.to_string(),
            ticker_i: i.to_string(),
            ticker_j: j.map(str::to_string),
            h: 1,
            value,
            absent,
            n_eff: None,
            asof_micros: self.asof,
            target_micros: target,
            computed_micros: self.run.computed_micros,
            fitted_through_micros: span.0,
            fit_from_micros: span.1,
            model: self.hz.label(),
            params: J::Map(params.to_vec()).dump(),
            fitted: true,
            after_gap: false,
            code: self.run.code.clone(),
            run_id: self.run.run_id(),
        }
    }
}

fn with(p: &[(&'static str, J)], more: Vec<(&'static str, J)>) -> Vec<(&'static str, J)> {
    let mut out = p.to_vec();
    out.extend(more);
    out
}

use crate::calc::iso;

fn when(micros: i64) -> String {
    jiff::Timestamp::from_microsecond(micros)
        .map(|t| t.strftime("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|_| micros.to_string())
}

/// One fitted horizon's rows, given its returns and the newest asof stored
/// for it.
pub fn compute(
    hz: &Fitted,
    returns: &Returns,
    stored: Option<i64>,
    run: &Run,
    critical: &mut Critical,
) -> Outcome {
    let (universe, returns) = match &hz.instruments {
        Some(declared) => (declared.clone(), returns.only(declared)),
        None => {
            let mut all: Vec<String> = returns.ticker.clone();
            all.sort();
            all.dedup();
            (all, returns.clone())
        }
    };
    let returns = &returns;
    let Some(newest) = (0..returns.ts.len())
        .filter(|k| returns.value[*k].is_some())
        .map(|k| returns.close_ts[k])
        .max()
    else {
        return Outcome {
            rows: Vec::new(),
            said: format!("{}: skipped, no returns", hz.name),
        };
    };
    if stored.is_some_and(|s| newest <= s) {
        return Outcome {
            rows: Vec::new(),
            said: format!("{}: nothing new since {}", hz.name, when(newest)),
        };
    }
    let full = joint::joint(
        &returns.ticker,
        &returns.ts,
        &returns.close_ts,
        &returns.value,
    )
    .map_err(|e| e.reason);
    let reaches = full
        .as_ref()
        .ok()
        .filter(|j| j.rows() > 0)
        .is_some_and(|j| j.close_ts[j.rows() - 1] == newest && j.width() == universe.len());
    let full = match (full, reaches) {
        (Ok(j), true) => j,
        (full, _) => {
            let has: std::collections::BTreeSet<&String> = (0..returns.ts.len())
                .filter(|k| returns.close_ts[*k] == newest && returns.value[*k].is_some())
                .map(|k| &returns.ticker[k])
                .collect();
            let without: Vec<&str> = universe
                .iter()
                .filter(|t| !has.contains(t))
                .map(String::as_str)
                .collect();
            let why = match full {
                Err(refused) if without.is_empty() => refused,
                _ => format!(
                    "no joint return at {}: {} {} none",
                    when(newest),
                    without.join(", "),
                    if without.len() == 1 { "has" } else { "have" }
                ),
            };
            let base = Base {
                hz,
                run,
                asof: newest,
            };
            return Outcome {
                rows: absent(&base, &universe, &why),
                said: format!("{}: absent, {why}", hz.name),
            };
        }
    };
    let last = full.rows() - 1;
    let asof = full.close_ts[last];
    let bar_open = full.ts[last];
    let base = Base { hz, run, asof };
    let tickers = full.tickers.clone();
    let walked = match walk(hz, returns, asof) {
        Ok(w) => w,
        Err(why) => {
            let mut rows = absent(&base, &tickers, &why);
            rows.extend(turbulence(&base, &full, bar_open));
            return Outcome {
                rows,
                said: format!("{}: absent, {why}", hz.name),
            };
        }
    };
    let p = params(hz, Some((walked.a, walked.b)));
    let span = (Some(walked.close), Some(walked.fit_from));
    let rho = corr::normalise(&walked.sigma);
    let mut rows = Vec::new();
    for (i, a) in walked.tickers.iter().enumerate() {
        for (j, b) in walked.tickers.iter().enumerate().skip(i) {
            let mut put = |measure: &str, v: f64| {
                let mut row = base.row(VARCOV, measure, a, Some(b), Ok(v), asof, &p, span);
                row.n_eff = Some(walked.n_eff);
                row.after_gap = walked.after_gap;
                rows.push(row);
            };
            put("covariance", walked.sigma[(i, j)]);
            if i != j {
                put("correlation", rho[(i, j)]);
                put("correlation_target", walked.rbar[(i, j)]);
            }
        }
    }
    rows.extend(derived(&base, &walked, returns, &full, bar_open, &p, span));
    rows.extend(regime_rows(&base, &walked, &p, span, critical));
    rows.extend(turbulence(&base, &full, bar_open));
    Outcome {
        rows,
        said: format!(
            "{}: {} instruments at {}",
            hz.name,
            walked.tickers.len(),
            when(asof)
        ),
    }
}

fn derived(
    base: &Base,
    walked: &Walk,
    returns: &Returns,
    full: &joint::Joint,
    bar_open: i64,
    p: &[(&'static str, J)],
    span: (Option<i64>, Option<i64>),
) -> Vec<Row> {
    let asof = base.asof;
    let tickers = &walked.tickers;
    let sigma = &walked.sigma;
    let mut rows = Vec::new();
    if tickers.iter().any(|t| t == REFERENCE) {
        match matrix::beta(sigma, tickers, REFERENCE) {
            Ok(betas) => {
                for (t, b, idio) in betas {
                    rows.push(base.row("beta", "beta", &t, Some(REFERENCE), Ok(b), asof, p, span));
                    rows.push(base.row(
                        "beta",
                        "idiosyncratic_share",
                        &t,
                        Some(REFERENCE),
                        Ok(idio),
                        asof,
                        p,
                        span,
                    ));
                }
            }
            Err(why) => {
                for t in tickers.iter().filter(|t| *t != REFERENCE) {
                    for m in ["beta", "idiosyncratic_share"] {
                        rows.push(base.row(
                            "beta",
                            m,
                            t,
                            Some(REFERENCE),
                            Err(why.reason.clone()),
                            asof,
                            p,
                            span,
                        ));
                    }
                }
            }
        }
    }
    match matrix::absorption(sigma, 1) {
        Ok((cov_ar, cor_ar)) => {
            rows.push(base.row(
                "absorption",
                "covariance_ar",
                EVERYONE,
                None,
                Ok(cov_ar),
                asof,
                p,
                span,
            ));
            rows.push(base.row(
                "absorption",
                "correlation_ar",
                EVERYONE,
                None,
                Ok(cor_ar),
                asof,
                p,
                span,
            ));
        }
        Err(why) => {
            for m in ["covariance_ar", "correlation_ar"] {
                rows.push(base.row(
                    "absorption",
                    m,
                    EVERYONE,
                    None,
                    Err(why.reason.clone()),
                    asof,
                    p,
                    span,
                ));
            }
        }
    }
    // The last bar against Σ from a second walk through the previous close.
    let none = (None, None);
    if full.rows() < 2 {
        for m in SURPRISE {
            rows.push(base.row(
                "surprise",
                m,
                EVERYONE,
                None,
                Err("no bar before the last to forecast from".into()),
                bar_open,
                p,
                none,
            ));
        }
        return rows;
    }
    let prev = full.close_ts[full.rows() - 2];
    let found = walk(base.hz, &returns.through(prev), prev).and_then(|before| {
        matrix::surprise(full.row(full.rows() - 1), &before.sigma)
            .map(|s| (before, s))
            .map_err(|e| e.reason)
    });
    match found {
        Ok((before, s)) => {
            let bp = params(base.hz, Some((before.a, before.b)));
            let bspan = (Some(before.close), Some(before.fit_from));
            let values = [
                Ok(s.mahalanobis),
                Ok(s.chi2_percentile),
                Ok(s.magnitude_surprise),
                s.correlation_surprise
                    .ok_or_else(|| "no magnitude to divide by: no instrument moved".to_string()),
            ];
            for (m, v) in SURPRISE.iter().zip(values) {
                rows.push(base.row("surprise", m, EVERYONE, None, v, bar_open, &bp, bspan));
            }
        }
        Err(why) => {
            for m in SURPRISE {
                rows.push(base.row(
                    "surprise",
                    m,
                    EVERYONE,
                    None,
                    Err(why.clone()),
                    bar_open,
                    p,
                    none,
                ));
            }
        }
    }
    rows
}

fn regime_rows(
    base: &Base,
    walked: &Walk,
    p: &[(&'static str, J)],
    span: (Option<i64>, Option<i64>),
    critical: &mut Critical,
) -> Vec<Row> {
    let asof = base.asof;
    let hz = base.hz;
    let bar = width(&hz.name).expect("declared::read checked it");
    let n = walked.closes.len();
    let k = walked.tickers.len();
    let z = DMatrix::from_fn(n, k, |r, c| walked.fits[c].at.z[r]);
    let mut rows = Vec::new();

    // constancy
    let cp = with(
        p,
        vec![
            ("lags", J::Int(CONSTANCY_LAGS as i64)),
            ("days", J::Int(CONSTANCY_DAYS)),
        ],
    );
    let window = n.min((CONSTANCY_DAYS * DAY_US / bar) as usize);
    let tail_z = z.rows(n - window, window).into_owned();
    match regime::constancy(&tail_z, &walked.qbar, CONSTANCY_LAGS) {
        Ok(c) => {
            for (m, v) in CONSTANCY.iter().zip([c.statistic, c.p_value]) {
                let mut row = base.row("constancy", m, EVERYONE, None, Ok(v), asof, &cp, span);
                row.n_eff = Some(c.n as f64);
                rows.push(row);
            }
        }
        Err(why) => {
            for m in CONSTANCY {
                rows.push(base.row(
                    "constancy",
                    m,
                    EVERYONE,
                    None,
                    Err(why.reason.clone()),
                    asof,
                    &cp,
                    span,
                ));
            }
        }
    }

    // monitor
    if let Some(days) = monitor_epoch_days(&hz.name) {
        let epoch = days * DAY_US;
        let start = asof.div_euclid(epoch) * epoch;
        let inside: Vec<usize> = (0..n)
            .filter(|r| walked.closes[*r] > start - epoch && walked.closes[*r] <= asof)
            .collect();
        let m = inside
            .iter()
            .filter(|r| walked.closes[**r] <= start)
            .count();
        let window = DMatrix::from_fn(inside.len(), k, |r, c| z[(inside[r], c)]);
        let mp = with(
            p,
            vec![
                ("epoch_days", J::Int(days)),
                ("epoch_start", J::text(&iso(start))),
                ("m", J::Int(m as i64)),
                ("alpha", J::Float(MONITOR_ALPHA)),
                ("gamma", J::Float(MONITOR_GAMMA)),
                ("T", J::Float(MONITOR_T)),
            ],
        );
        let pairs = k * (k - 1) / 2;
        let found = critical.at(pairs.max(1)).and_then(|c| {
            regime::monitor(&window, m, MONITOR_T, MONITOR_GAMMA, c).map_err(|e| e.reason)
        });
        match found {
            Ok(f) => {
                let name = |(i, j): (usize, usize)| {
                    J::List(vec![
                        J::text(&walked.tickers[i]),
                        J::text(&walked.tickers[j]),
                    ])
                };
                let change_at = f.change.map(|c| iso(walked.closes[inside[m + c - 1]]));
                let said = with(
                    &mp,
                    vec![
                        ("k", J::Int(f.k as i64)),
                        ("critical", J::Float(f.critical)),
                        ("first", f.first.map_or(J::Null, |v| J::Int(v as i64))),
                        ("pair", f.pair.map_or(J::Null, name)),
                        ("change", f.change.map_or(J::Null, |v| J::Int(v as i64))),
                        ("change_at", change_at.map_or(J::Null, |v| J::text(&v))),
                    ],
                );
                let mut put = |measure: &str, i: &str, j: Option<&str>, v: f64| {
                    let mut row = base.row("monitor", measure, i, j, Ok(v), asof, &said, span);
                    row.n_eff = Some(f.k as f64);
                    rows.push(row);
                };
                put("wied_galeano_ratio", EVERYONE, None, f.ratio);
                put(
                    "wied_galeano_alarm",
                    EVERYONE,
                    None,
                    if f.alarm { 1.0 } else { 0.0 },
                );
                for ((i, j), r) in &f.pairs {
                    put(
                        "wied_galeano_ratio",
                        &walked.tickers[*i],
                        Some(&walked.tickers[*j]),
                        *r,
                    );
                }
            }
            Err(why) => {
                for m in MONITOR {
                    rows.push(base.row(
                        "monitor",
                        m,
                        EVERYONE,
                        None,
                        Err(why.clone()),
                        asof,
                        &mp,
                        span,
                    ));
                }
            }
        }
    }

    // tail
    let tp = with(
        p,
        vec![
            ("method", J::text("fhs")),
            ("year_days", J::Int(TAIL_YEAR_DAYS)),
            ("min_residuals", J::Int(TAIL_MIN as i64)),
        ],
    );
    let year = (TAIL_YEAR_DAYS * DAY_US / bar) as usize;
    for (i, t) in walked.tickers.iter().enumerate() {
        let all = &walked.fits[i].at.z;
        let z = &all[all.len().saturating_sub(year)..];
        match regime::fhs(z, walked.sigma[(i, i)], TAIL_MIN) {
            Ok(tail) => {
                let figures = [
                    Ok(tail.sigma_next),
                    Ok(tail.var_99),
                    Ok(tail.var_975),
                    Ok(tail.es_975),
                    tail.es_to_var
                        .ok_or_else(|| "VaR 99% is not a loss".to_string()),
                ];
                for (m, v) in TAIL.iter().zip(figures) {
                    let mut row = base.row("tail", m, t, None, v, asof, &tp, span);
                    row.n_eff = Some(z.len() as f64);
                    rows.push(row);
                }
            }
            Err(why) => {
                for m in TAIL {
                    rows.push(base.row(
                        "tail",
                        m,
                        t,
                        None,
                        Err(why.reason.clone()),
                        asof,
                        &tp,
                        span,
                    ));
                }
            }
        }
    }
    rows
}

/// Every row of a horizon whose Σ is absent, with the same reason, as
/// `py/signals`' `absent` and `derived_absent`.
fn absent(base: &Base, tickers: &[String], why: &str) -> Vec<Row> {
    let asof = base.asof;
    let hz = base.hz;
    let p = params(hz, None);
    let none = (None, None);
    let gone = || Err(why.to_string());
    let mut rows = Vec::new();
    for (i, a) in tickers.iter().enumerate() {
        for b in &tickers[i..] {
            rows.push(base.row(VARCOV, "covariance", a, Some(b), gone(), asof, &p, none));
            if a != b {
                rows.push(base.row(VARCOV, "correlation", a, Some(b), gone(), asof, &p, none));
                rows.push(base.row(
                    VARCOV,
                    "correlation_target",
                    a,
                    Some(b),
                    gone(),
                    asof,
                    &p,
                    none,
                ));
            }
        }
    }
    if tickers.iter().any(|t| t == REFERENCE) {
        for t in tickers.iter().filter(|t| *t != REFERENCE) {
            for m in ["beta", "idiosyncratic_share"] {
                rows.push(base.row("beta", m, t, Some(REFERENCE), gone(), asof, &p, none));
            }
        }
    }
    for t in tickers {
        for m in TAIL {
            rows.push(base.row("tail", m, t, None, gone(), asof, &p, none));
        }
    }
    for m in ["covariance_ar", "correlation_ar"] {
        rows.push(base.row("absorption", m, EVERYONE, None, gone(), asof, &p, none));
    }
    for m in SURPRISE {
        rows.push(base.row("surprise", m, EVERYONE, None, gone(), asof, &p, none));
    }
    for m in CONSTANCY {
        rows.push(base.row("constancy", m, EVERYONE, None, gone(), asof, &p, none));
    }
    if monitor_epoch_days(&hz.name).is_some() {
        for m in MONITOR {
            rows.push(base.row("monitor", m, EVERYONE, None, gone(), asof, &p, none));
        }
    }
    rows
}

/// Kritzman and Li's turbulence of the last bar: no model, as the EWMA
/// horizons write it.
fn turbulence(base: &Base, full: &joint::Joint, bar_open: i64) -> Vec<Row> {
    let found = matrix::turbulence(&full.values, full.rows(), full.width()).map_err(|e| e.reason);
    let tp = vec![("n", J::Int(full.rows() as i64))];
    let mut rows = Vec::new();
    for (k, m) in ["turbulence", "percentile"].iter().enumerate() {
        let v = found.clone().map(|(t, p)| if k == 0 { t } else { p });
        let mut row = base.row(
            "turbulence",
            m,
            EVERYONE,
            None,
            v,
            bar_open,
            &tp,
            (None, None),
        );
        row.model = "sample-covariance".to_string();
        row.fitted = false;
        rows.push(row);
    }
    rows
}
