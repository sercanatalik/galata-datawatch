//! **The book's figures** (`book-risk`, design D3 and D4).
//!
//! Σ is galata-quant's EWMA (λ 0.94) over the daily log returns of the held
//! factors only — not the stored `varcov` signal, which is over every
//! captured market and waits on the youngest — and from it the 1-day VaR at
//! 99%, z₀.₉₉·√(wᵀΣw) with w the netted exposures in USD, and each factor's
//! component VaR and share of it. Every figure is galata-quant's.

use std::collections::BTreeMap;

use galata_quant::{ewma, joint, var};
use nalgebra::DMatrix;

use crate::book::{Book, Unmeasured};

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
#[derive(Debug, Clone, PartialEq)]
pub struct Risk {
    /// 1-day VaR at 99%, USD.
    pub var_99_usd: f64,
    /// Each factor's share, by factor.
    pub shares: Vec<Share>,
    /// The joint daily returns Σ rests on.
    pub returns: usize,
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
    Ok(Risk {
        var_99_usd,
        shares,
        returns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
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
            account: "main".into(),
            instrument: i.into(),
            amount: a,
            delta: None,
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
    fn components_sum_to_the_books_var() {
        let b = book(&holdings(), &priced());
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
        let b = book(&holdings(), &priced());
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
        let b = book(&holdings(), &priced());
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

    #[test]
    fn one_factor_is_its_own_variance() {
        let h = Holding {
            venue: "hyperliquid".into(),
            account: "main".into(),
            instrument: "BTC".into(),
            amount: 1.0,
            delta: None,
        };
        let b = book(&[h], &priced());
        let r = risk(&b, &[("BTC".into(), walk(100, 1, 90_000.0))].into()).unwrap();
        assert!(r.var_99_usd > 0.0);
        assert_eq!(r.shares.len(), 1);
        assert!((r.shares[0].share_pct - 100.0).abs() < 1e-9);
    }
}
