//! **The book's figures** (`book-risk`, design D3 and D4).
//!
//! Σ is galata-quant's EWMA (λ 0.94) over the daily log returns of the held
//! factors only — not the stored `varcov` signal, which is over every
//! captured market and waits on the youngest — and from it the 1-day VaR at
//! 99%, z₀.₉₉·√(wᵀΣw) with w the netted exposures in USD, and each factor's
//! component VaR and share of it. Every figure is galata-quant's.

use std::collections::BTreeMap;

use galata_quant::{ewma, joint, valuation, var};
use nalgebra::DMatrix;

use crate::assets::Assets;
use crate::book::{self, Book, Holding, Leg, Unmeasured};

/// The decay.
pub const LAM: f64 = 0.94;

/// One closed daily bar of a factor: its open and its close price.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Daily {
    /// The day's open, micros.
    pub start: i64,
    /// Its closing price.
    pub close: f64,
}

/// One factor's share of VaR.
#[derive(Debug, Clone, PartialEq)]
pub struct Share {
    pub factor: String,
    /// Its netted exposure, USD.
    pub exposure_usd: f64,
    /// Its component VaR, USD; negative when it hedges.
    pub component_usd: f64,
    /// Component over VaR, percent.
    pub share_pct: f64,
}

/// The VaR figures of a measured book.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Risk {
    /// 1-day VaR at 99%, USD.
    pub var_99_usd: f64,
    /// Each factor's share, by factor.
    pub shares: Vec<Share>,
    /// The joint daily returns Σ rests on.
    pub returns: usize,
    /// Each factor's daily volatility, √Σ_ff, from the same fit
    /// (`extend-book-risk` D4).
    pub vols: BTreeMap<String, f64>,
    /// The factors in Σ's order, and Σ itself, so a strategy's risk is
    /// measured under exactly the book's (`add-strategy-risk`, D2).
    pub factors: Vec<String>,
    pub sigma: nalgebra::DMatrix<f64>,
}

const DAY: i64 = 86_400_000_000;

/// Σ over the held factors from their daily bars, refused as galata-quant
/// refuses it, and the VaR figures of the book's exposures under it.
pub fn risk(book: &Book, history: &BTreeMap<String, Vec<Daily>>) -> Result<Risk, Vec<Unmeasured>> {
    let factors: Vec<&String> = book.exposures.keys().collect();
    if factors.is_empty() {
        return Ok(Risk {
            var_99_usd: 0.0,
            shares: Vec::new(),
            returns: 0,
            vols: BTreeMap::new(),
            factors: Vec::new(),
            sigma: nalgebra::DMatrix::zeros(0, 0),
        });
    }
    let mut missing = Vec::new();
    let (mut ticker, mut ts, mut close_ts, mut value) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for f in &factors {
        let bars = history.get(*f).map(Vec::as_slice).unwrap_or(&[]);
        if bars.len() < 2 {
            missing.push(Unmeasured::new(
                (*f).clone(),
                "no daily history for this factor",
            ));
            continue;
        }
        for pair in bars.windows(2) {
            let contiguous = pair[1].start == pair[0].start + DAY;
            ticker.push((*f).clone());
            ts.push(pair[1].start);
            close_ts.push(pair[1].start + DAY);
            value.push(contiguous.then(|| (pair[1].close / pair[0].close).ln()));
        }
    }
    if !missing.is_empty() {
        return Err(missing);
    }
    let sigma_of =
        |names: &[String]| -> Result<(Vec<String>, DMatrix<f64>, usize), Vec<Unmeasured>> {
            if names.len() == 1 {
                // One factor: its own EWMA variance, the same recursion on a
                // sample of one column (galata-quant's joint needs two tickers).
                let r: Vec<f64> = value.iter().copied().flatten().collect();
                let (w, path) = ewma::ewma_path(&r, r.len(), 1, &names[0], LAM, None)
                    .map_err(|e| vec![Unmeasured::new(names[0].clone(), e.reason)])?;
                let _ = w;
                return Ok((
                    names.to_vec(),
                    path.last().expect("a path past its warm-up").clone(),
                    r.len(),
                ));
            }
            let j = joint::joint(&ticker, &ts, &close_ts, &value)
                .map_err(|e| vec![Unmeasured::new("the book", e.reason)])?;
            let fit = ewma::ewma(&j, LAM, None)
                .map_err(|e| vec![Unmeasured::new(j.youngest.clone(), e.reason)])?;
            Ok((
                j.tickers.clone(),
                fit.sigma.last().expect("a fit past its warm-up").clone(),
                j.rows(),
            ))
        };
    let names: Vec<String> = factors.iter().map(|f| (*f).clone()).collect();
    let (order, sigma, returns) = sigma_of(&names)?;
    let w: Vec<f64> = order.iter().map(|f| book.exposures[f]).collect();
    let unmeasurable = |e: galata_quant::Refused| vec![Unmeasured::new("the book", e.reason)];
    let var_99_usd = var::parametric(&sigma, &w, var::Z99).map_err(unmeasurable)?;
    let comps = var::components(&sigma, &w, var::Z99).map_err(unmeasurable)?;
    let shares = order
        .iter()
        .zip(&w)
        .zip(comps)
        .map(|((f, exposure), c)| Share {
            factor: f.clone(),
            exposure_usd: *exposure,
            component_usd: c.component,
            share_pct: if var_99_usd > 0.0 {
                100.0 * c.component / var_99_usd
            } else {
                0.0
            },
        })
        .collect();
    let vols = order
        .iter()
        .enumerate()
        .map(|(i, f)| (f.clone(), sigma[(i, i)].max(0.0).sqrt()))
        .collect();
    Ok(Risk {
        var_99_usd,
        shares,
        returns,
        vols,
        factors: order,
        sigma,
    })
}

/// One underlying's options, summed over every venue and account.
#[derive(Debug, Clone, PartialEq)]
pub struct Underlying {
    pub factor: String,
    /// Σ amount × gamma, per USD of the underlying; `None` when an option
    /// states no gamma.
    pub gamma: Option<f64>,
    /// Σ amount × vega, USD per volatility point; `None` when an option
    /// states no vega.
    pub vega: Option<f64>,
    /// ½·max(0, −Γ)·(z₀.₉₉·σ·S)², USD.
    pub gamma_loss_99_usd: Option<f64>,
    /// |Σ vega| × the shock, USD.
    pub vega_loss_usd: Option<f64>,
}

/// The options' figures beside the VaR (`extend-book-risk` D4, D5): never
/// added to it.
#[derive(Debug, Clone, PartialEq)]
pub struct OptionFigures {
    /// Each underlying with an option, by factor.
    pub underlyings: Vec<Underlying>,
    /// The book's, the sum over underlyings; `None` when one is unmeasured.
    pub gamma_loss_99_usd: Option<f64>,
    pub vega_loss_usd: Option<f64>,
    /// The shock the vega losses are stated at, in volatility points.
    pub vega_shock_points: f64,
    /// Why a figure is missing, naming each option or factor.
    pub unmeasured: Vec<Unmeasured>,
}

/// The options' gamma and vega losses, from the holdings, each factor's
/// price, and σ from the VaR's own fit (`None` when the VaR could not be
/// measured).
pub fn options(
    holdings: &[Holding],
    prices: &BTreeMap<String, f64>,
    assets: &Assets,
    risk: Option<&Risk>,
    vega_shock_points: f64,
) -> OptionFigures {
    let mut by: BTreeMap<String, (Option<f64>, Option<f64>)> = BTreeMap::new();
    let mut unmeasured = Vec::new();
    for h in holdings.iter().filter(|h| h.leg == Leg::Option) {
        let Ok(Some(f)) = book::factor(h, assets) else {
            // Its factor's reason is already the book's.
            continue;
        };
        let (g, v) = by.entry(f).or_insert((Some(0.0), Some(0.0)));
        match h.gamma {
            Some(x) => *g = g.map(|g| g + h.amount * x),
            None => {
                *g = None;
                unmeasured.push(Unmeasured::new(
                    h.name(),
                    "its venue states no gamma for it",
                ));
            }
        }
        match h.vega {
            Some(x) => *v = v.map(|v| v + h.amount * x),
            None => {
                *v = None;
                unmeasured.push(Unmeasured::new(h.name(), "its venue states no vega for it"));
            }
        }
    }
    let underlyings: Vec<Underlying> = by
        .into_iter()
        .map(|(factor, (gamma, vega))| {
            let sigma = risk.and_then(|r| r.vols.get(&factor).copied());
            let price = prices.get(&factor).copied();
            if gamma.is_some() && (sigma.is_none() || price.is_none()) {
                unmeasured.push(Unmeasured::new(
                    factor.clone(),
                    "no daily volatility or price for its options' gamma",
                ));
            }
            // The arithmetic is galata-quant's (`consolidate-valuation`).
            let gamma_loss_99_usd = match (gamma, sigma, price) {
                (Some(g), Some(s), Some(p)) => Some(valuation::gamma_loss_99(g, s, p)),
                _ => None,
            };
            Underlying {
                gamma_loss_99_usd,
                vega_loss_usd: vega.map(|v| valuation::vega_loss(v, vega_shock_points)),
                factor,
                gamma,
                vega,
            }
        })
        .collect();
    unmeasured.sort();
    OptionFigures {
        gamma_loss_99_usd: underlyings.iter().map(|u| u.gamma_loss_99_usd).sum(),
        vega_loss_usd: underlyings.iter().map(|u| u.vega_loss_usd).sum(),
        underlyings,
        vega_shock_points,
        unmeasured,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assets::Assets;
    use crate::book::{Holding, book};

    /// `n` days of closes for a factor: a deterministic walk.
    fn walk(n: usize, seed: u64, start_price: f64) -> Vec<Daily> {
        let mut p = start_price;
        (0..n)
            .map(|d| {
                let shock =
                    ((((d as u64) * 7919 + seed * 104_729) % 2001) as f64 - 1000.0) / 40_000.0;
                p *= 1.0 + shock;
                Daily {
                    start: 20_000 * DAY + d as i64 * DAY,
                    close: p,
                }
            })
            .collect()
    }

    fn holdings() -> Vec<Holding> {
        let h = |i: &str, a: f64| Holding {
            venue: "hyperliquid".into(),
            account: "acct".into(),
            underlying: Some(i.into()),
            instrument: i.into(),
            amount: a,
            ..Default::default()
        };
        vec![h("BTC", 1.0), h("ETH", -10.0), h("NVDA", 50.0)]
    }

    fn priced() -> BTreeMap<String, f64> {
        [
            ("BTC".into(), 90_000.0),
            ("ETH".into(), 1_600.0),
            ("NVDA".into(), 180.0),
        ]
        .into()
    }

    #[test]
    fn booking_risk_matches_pre_cutover_measurement() {
        use crate::markets::{positions, tests::position};
        use serde_json::json;
        // Recorded with the pre-cutover reader on the same synthetic paths.
        let state = json!({"kinds":{"positions":{"rows":[
            {"ticker":"BTC","size":"1"}, {"ticker":"ETH","size":"-10"},
            {"ticker":"NVDA","size":"50"}
        ]}}});
        let booked = vec![
            position("hyperliquid", "BTC", "BTC", "1", false),
            position("hyperliquid", "ETH", "ETH", "-10", false),
            position("hyperliquid", "NVDA", "NVDA", "50", false),
        ];
        let mut held = positions("hyperliquid", "acct", &state, booked).unwrap();
        let market = "ETH-20261225-2000-C";
        held.extend(
            positions(
                "derive-xyz",
                "sub1",
                &json!({"kinds":{"position_state":{"rows":[
                    {"ticker":market,"amount":"-10","delta":"0.3","gamma":"0.001","vega":"3"}
                ]}}}),
                vec![position("derive-xyz", market, "ETH", "-10", true)],
            )
            .unwrap(),
        );
        let history = [
            ("BTC".into(), walk(200, 1, 90_000.0)),
            ("ETH".into(), walk(200, 2, 1_600.0)),
            ("NVDA".into(), walk(200, 3, 180.0)),
        ]
        .into();
        let b = book(&held, &priced(), &Assets::default());
        let r = risk(&b, &history).unwrap();
        let o = options(&held, &priced(), &Assets::default(), Some(&r), 5.0);
        assert_eq!(
            b.exposures,
            [
                ("BTC".into(), 90000.),
                ("ETH".into(), -20800.),
                ("NVDA".into(), 9000.)
            ]
            .into()
        );
        assert_eq!((b.gross_usd, b.net_usd), (Some(119800.), Some(78200.)));
        assert!((r.var_99_usd - 3593.0667548925744).abs() < 1e-9);
        assert_eq!(
            (o.underlyings[0].gamma, o.underlyings[0].vega),
            (Some(-0.01), Some(-30.))
        );
        assert!((o.gamma_loss_99_usd.unwrap() - 10.792538737068215).abs() < 1e-10);
        assert_eq!(o.vega_loss_usd, Some(150.));
    }

    #[test]
    fn components_sum_to_the_books_var() {
        let b = book(&holdings(), &priced(), &Assets::default());
        let history: BTreeMap<String, Vec<Daily>> = [
            ("BTC".into(), walk(200, 1, 90_000.0)),
            ("ETH".into(), walk(200, 2, 1_600.0)),
            ("NVDA".into(), walk(200, 3, 180.0)),
        ]
        .into();
        let r = risk(&b, &history).unwrap();
        let sum: f64 = r.shares.iter().map(|s| s.component_usd).sum();
        assert!(
            ((sum - r.var_99_usd) / r.var_99_usd).abs() < 1e-9,
            "{sum} vs {}",
            r.var_99_usd
        );
        assert!((r.shares.iter().map(|s| s.share_pct).sum::<f64>() - 100.0).abs() < 1e-6);
        assert_eq!(r.returns, 199);
    }

    #[test]
    fn a_factor_with_no_history_is_named() {
        let b = book(&holdings(), &priced(), &Assets::default());
        let history: BTreeMap<String, Vec<Daily>> = [
            ("BTC".into(), walk(200, 1, 90_000.0)),
            ("ETH".into(), walk(200, 2, 1_600.0)),
        ]
        .into();
        assert_eq!(
            risk(&b, &history).unwrap_err(),
            vec![Unmeasured::new("NVDA", "no daily history for this factor")]
        );
    }

    #[test]
    fn a_young_factor_is_named_as_galata_quant_names_it() {
        let b = book(&holdings(), &priced(), &Assets::default());
        let history: BTreeMap<String, Vec<Daily>> = [
            ("BTC".into(), walk(200, 1, 90_000.0)),
            ("ETH".into(), walk(200, 2, 1_600.0)),
            ("NVDA".into(), walk(20, 3, 180.0)),
        ]
        .into();
        let why = risk(&b, &history).unwrap_err();
        assert_eq!(why.len(), 1);
        assert_eq!(why[0].what, "NVDA");
        assert!(why[0].why.contains("under warmup=33"), "{}", why[0].why);
    }

    fn option(factor: &str, amount: f64, gamma: Option<f64>, vega: Option<f64>) -> Holding {
        Holding {
            venue: "derive-xyz".into(),
            account: "sub1".into(),
            underlying: Some(factor.into()),
            option: None,
            instrument: format!("{factor}-20261225-2000-C"),
            leg: Leg::Option,
            amount,
            delta: Some(0.3),
            gamma,
            vega,
            theta: None,
        }
    }

    fn at(factor: &str, vol: f64) -> Risk {
        Risk {
            var_99_usd: 1.0,
            shares: Vec::new(),
            returns: 100,
            vols: [(factor.to_string(), vol)].into(),
            ..Risk::default()
        }
    }

    #[test]
    fn a_short_strangle_states_its_gamma_loss_beside_the_var() {
        // Γ = −0.02 per USD (two legs of −10 at 0.001), ETH at 2,000, σ 3%.
        let holdings = [
            option("ETH", -10.0, Some(0.001), Some(3.0)),
            option("ETH", -10.0, Some(0.001), Some(3.0)),
        ];
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 2_000.0)].into();
        let o = options(
            &holdings,
            &prices,
            &Assets::default(),
            Some(&at("ETH", 0.03)),
            5.0,
        );
        let want = 0.5 * 0.02 * (var::Z99 * 0.03 * 2_000.0_f64).powi(2);
        let got = o.underlyings[0].gamma_loss_99_usd.unwrap();
        assert!((got - want).abs() < 1e-9, "{got} {want}");
        assert!((got - 194.77).abs() < 0.5, "{got}");
        assert_eq!(o.gamma_loss_99_usd, Some(got));
        assert!(o.unmeasured.is_empty());
    }

    #[test]
    fn long_gamma_states_zero() {
        let prices: BTreeMap<String, f64> = [("BTC".to_string(), 90_000.0)].into();
        let o = options(
            &[option("BTC", 1.0, Some(0.001), Some(1.0))],
            &prices,
            &Assets::default(),
            Some(&at("BTC", 0.02)),
            5.0,
        );
        assert_eq!(o.underlyings[0].gamma_loss_99_usd, Some(0.0));
    }

    #[test]
    fn short_vega_at_the_default_shock() {
        // −60 USD per point: three legs of −10 at 2.0.
        let holdings = [
            option("ETH", -10.0, Some(0.0), Some(2.0)),
            option("ETH", -10.0, Some(0.0), Some(2.0)),
            option("ETH", -10.0, Some(0.0), Some(2.0)),
        ];
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 2_000.0)].into();
        let o = options(
            &holdings,
            &prices,
            &Assets::default(),
            Some(&at("ETH", 0.03)),
            crate::limits::VEGA_SHOCK_DEFAULT,
        );
        assert_eq!(o.underlyings[0].vega, Some(-60.0));
        assert_eq!(o.vega_loss_usd, Some(300.0));
        assert_eq!(o.vega_shock_points, 5.0);
    }

    #[test]
    fn an_option_without_a_gamma_withholds_the_gamma_loss_and_not_the_var() {
        let holdings = [option("ETH", -10.0, None, Some(2.0))];
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 2_000.0)].into();
        let o = options(
            &holdings,
            &prices,
            &Assets::default(),
            Some(&at("ETH", 0.03)),
            5.0,
        );
        assert_eq!(o.gamma_loss_99_usd, None);
        assert_eq!(o.vega_loss_usd, Some(100.0));
        assert_eq!(o.unmeasured.len(), 1);
        assert!(o.unmeasured[0].why.contains("no gamma"));
        // The VaR is the book's and does not read the options' figures.
        let b = book(&holdings, &prices, &Assets::default());
        assert!(b.unmeasured.is_empty());
    }

    #[test]
    fn the_vols_are_the_fits_own_diagonal() {
        let b = book(&holdings(), &priced(), &Assets::default());
        let history: BTreeMap<String, Vec<Daily>> = [
            ("BTC".into(), walk(400, 1, 90_000.0)),
            ("ETH".into(), walk(400, 2, 1_600.0)),
            ("NVDA".into(), walk(400, 3, 180.0)),
        ]
        .into();
        let r = risk(&b, &history).unwrap();
        assert_eq!(r.vols.len(), 3);
        assert!(r.vols.values().all(|v| *v > 0.0 && *v < 0.1));
    }

    #[test]
    fn one_factor_is_its_own_variance() {
        let h = Holding {
            venue: "hyperliquid".into(),
            account: "acct".into(),
            underlying: Some("BTC".into()),
            instrument: "BTC".into(),
            amount: 1.0,
            ..Default::default()
        };
        let b = book(&[h], &priced(), &Assets::default());
        let r = risk(&b, &[("BTC".into(), walk(100, 1, 90_000.0))].into()).unwrap();
        assert!(r.var_99_usd > 0.0);
        assert_eq!(r.shares.len(), 1);
        assert!((r.shares[0].share_pct - 100.0).abs() < 1e-9);
    }
}
