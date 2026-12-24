//! **Each strategy's risk in a book** (`add-strategy-risk`, `strategy-risk`).
//!
//! The drill-down names each strategy's signed units of each factor by the
//! book's own rules (galata-book); here they are summed by strategy name
//! across the book's accounts, valued at the book's own factor prices, and
//! weighed under the book's own Σ, so a strategy's figures reconcile with the
//! book's:
//!
//! ```text
//!   VaR alone   z·√(w_sᵀΣw_s)             as if it were the whole book
//!   VaR share   z·(w_sᵀΣw)/√(wᵀΣw)        Σ over strategies = the book's VaR
//! ```
//!
//! What the strategies do not account for, `w − Σ w_s` (a fill between the
//! two reads, a fold behind the account), is the `unattributed` row, so the
//! shares still sum to the VaR. A strategy that cannot be measured (a holding
//! the drill-down cannot value, an account whose strategies could not be
//! read, a factor the book does not hold) is named, and then no strategy's
//! figures are stated: a share computed without it would misattribute.

use std::collections::BTreeMap;

use galata_quant::var;

use crate::book::{Book, Unmeasured};
use crate::measure::Risk;

/// The row for what no strategy accounts for.
pub const UNATTRIBUTED: &str = "unattributed";

/// One strategy's risk.
#[derive(Debug, Clone, PartialEq)]
pub struct StrategyRisk {
    pub strategy: String,
    /// Its exposure by factor, USD, at the book's prices.
    pub exposure_usd: BTreeMap<String, f64>,
    pub var_alone_usd: f64,
    pub var_share_usd: f64,
    /// Its share as a percentage of the book's VaR.
    pub share_pct: f64,
}

/// The book's strategies' risk.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Strategies {
    /// Each strategy, by name.
    pub rows: Vec<StrategyRisk>,
    /// What no strategy accounts for, where anything is.
    pub unattributed: Option<StrategyRisk>,
    /// Σ VaR alone (the unattributed row included) − the book's VaR.
    pub diversification_usd: Option<f64>,
    /// Why no figure is stated, naming each strategy or the book.
    pub unmeasured: Vec<Unmeasured>,
}

/// Each strategy's units by factor across a book's accounts: by name, or
/// why it cannot be measured.
pub type Units = BTreeMap<String, Result<BTreeMap<String, f64>, Vec<Unmeasured>>>;

/// **Add one account's strategies to the book's**, by name: units sum, and
/// reasons gather.
pub fn add(book: &mut Units, account: crate::markets::StrategyUnits) {
    for (name, units) in account {
        let held = book.entry(name).or_insert_with(|| Ok(BTreeMap::new()));
        match (held, units) {
            (Ok(sum), Ok(units)) => {
                for (f, u) in units {
                    *sum.entry(f).or_default() += u;
                }
            }
            (held @ Ok(_), Err(why)) => *held = Err(why),
            (Err(reasons), Err(why)) => reasons.extend(why),
            (Err(_), Ok(_)) => {}
        }
    }
}

/// **Each strategy's VaR alone and share in the book**, under its risk.
pub fn measure(
    book: &Book,
    risk: &Result<Risk, Vec<Unmeasured>>,
    prices: &BTreeMap<String, f64>,
    units: &Units,
) -> Strategies {
    let mut unmeasured: Vec<Unmeasured> = units
        .values()
        .filter_map(|u| u.as_ref().err())
        .flatten()
        .cloned()
        .collect();
    let risk = match risk {
        Ok(r) if book.unmeasured.is_empty() => r,
        Ok(_) => {
            unmeasured.extend(book.unmeasured.iter().cloned());
            return unmeasured_only(unmeasured);
        }
        Err(why) => {
            unmeasured.extend(why.iter().cloned());
            return unmeasured_only(unmeasured);
        }
    };
    // Each strategy's exposure over the book's factors, in Σ's order.
    let order = &risk.factors;
    // Each factor's units over every strategy: a factor the book does not
    // hold whose strategies' units cancel (one's record of a holding the
    // venue has closed, offset by the account's remainder) is no exposure
    // of the book, and is left out rather than refusing every strategy.
    let mut across: BTreeMap<&String, f64> = BTreeMap::new();
    for held in units.values().filter_map(|u| u.as_ref().ok()) {
        for (f, u) in held {
            *across.entry(f).or_default() += u;
        }
    }
    let offset = |f: &String| {
        let gross: f64 = units
            .values()
            .filter_map(|u| u.as_ref().ok())
            .filter_map(|h| h.get(f))
            .map(|u| u.abs())
            .sum();
        across
            .get(f)
            .is_some_and(|net| net.abs() <= 1e-9 * gross.max(1.0))
    };
    let mut rows: Vec<(String, Vec<f64>)> = Vec::new();
    for (name, held) in units {
        let Ok(held) = held else { continue };
        let mut w = vec![0.0; order.len()];
        for (factor, u) in held {
            if u.abs() < 1e-12 {
                continue;
            }
            let (Some(i), Some(price)) =
                (order.iter().position(|f| f == factor), prices.get(factor))
            else {
                if !book.exposures.contains_key(factor) && offset(factor) {
                    continue;
                }
                unmeasured.push(Unmeasured::new(
                    name.clone(),
                    format!("it holds {factor}, which the book does not value"),
                ));
                continue;
            };
            w[i] = u * price;
        }
        rows.push((name.clone(), w));
    }
    if !unmeasured.is_empty() {
        return unmeasured_only(unmeasured);
    }
    let total: Vec<f64> = order.iter().map(|f| book.exposures[f]).collect();
    // What the strategies do not account for.
    let gross: f64 = total.iter().map(|x| x.abs()).sum();
    let rest: Vec<f64> = (0..order.len())
        .map(|i| total[i] - rows.iter().map(|(_, w)| w[i]).sum::<f64>())
        .collect();
    let has_rest = rest.iter().any(|x| x.abs() > 1e-9 * gross.max(1.0));
    let mut groups: Vec<Vec<f64>> = rows.iter().map(|(_, w)| w.clone()).collect();
    if has_rest {
        groups.push(rest.clone());
    }
    let grouped = match var::grouped(&risk.sigma, &total, &groups, var::Z99) {
        Ok(g) => g,
        Err(e) => return unmeasured_only(vec![Unmeasured::new("the book", e.reason)]),
    };
    let row = |name: &str, w: &[f64], g: &var::Grouped| StrategyRisk {
        strategy: name.to_string(),
        exposure_usd: order
            .iter()
            .zip(w)
            .filter(|(_, x)| x.abs() > 0.0)
            .map(|(f, x)| (f.clone(), *x))
            .collect(),
        var_alone_usd: g.alone,
        var_share_usd: g.share,
        share_pct: if risk.var_99_usd > 0.0 {
            100.0 * g.share / risk.var_99_usd
        } else {
            0.0
        },
    };
    let mut out = Strategies::default();
    for ((name, w), g) in rows.iter().zip(&grouped) {
        out.rows.push(row(name, w, g));
    }
    if has_rest {
        out.unattributed = Some(row(UNATTRIBUTED, &rest, &grouped[rows.len()]));
    }
    let alone: f64 = grouped.iter().map(|g| g.alone).sum();
    out.diversification_usd = Some(alone - risk.var_99_usd);
    out
}

fn unmeasured_only(mut unmeasured: Vec<Unmeasured>) -> Strategies {
    unmeasured.sort();
    unmeasured.dedup();
    Strategies {
        unmeasured,
        ..Strategies::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assets::Assets;
    use crate::book::{Holding, Leg, book};

    fn holding(
        venue: &str,
        instrument: &str,
        leg: Leg,
        amount: f64,
        delta: Option<f64>,
    ) -> Holding {
        Holding {
            venue: venue.into(),
            account: "synthetic".into(),
            underlying: Some(
                match instrument {
                    "BTC-PERP" => "BTC",
                    other => other,
                }
                .into(),
            ),
            instrument: instrument.into(),
            leg,
            amount,
            delta,
            ..Default::default()
        }
    }

    /// One factor, BTC, at a 2% daily volatility.
    fn btc_risk(b: &Book) -> Result<Risk, Vec<Unmeasured>> {
        let sigma = nalgebra::DMatrix::from_element(1, 1, 0.02 * 0.02);
        let w = [b.exposures["BTC"]];
        Ok(Risk {
            var_99_usd: var::parametric(&sigma, &w, var::Z99).unwrap(),
            factors: vec!["BTC".into()],
            sigma,
            ..Risk::default()
        })
    }

    fn prices() -> BTreeMap<String, f64> {
        [("BTC".to_string(), 50_000.0)].into()
    }

    fn units(pairs: &[(&str, f64)]) -> Result<BTreeMap<String, f64>, Vec<Unmeasured>> {
        Ok(pairs.iter().map(|(f, u)| (f.to_string(), *u)).collect())
    }

    #[test]
    fn a_factor_the_book_does_not_hold_whose_strategies_cancel_is_left_out() {
        // The account is flat GOLD; one strategy's record says +0.25, the
        // remainder -0.25. The book holds BTC only.
        let b = book(
            &[holding("hyperliquid", "BTC", Leg::Perp, 1.0, None)],
            &prices(),
            &Assets::default(),
        );
        let risk = btc_risk(&b);
        let u: Units = [
            ("algo".to_string(), units(&[("BTC", 1.0), ("GOLD", 0.25)])),
            ("rest".to_string(), units(&[("GOLD", -0.25)])),
        ]
        .into();
        let s = measure(&b, &risk, &prices(), &u);
        assert!(s.unmeasured.is_empty(), "{:?}", s.unmeasured);
        assert_eq!(
            s.rows
                .iter()
                .map(|r| r.strategy.as_str())
                .collect::<Vec<_>>(),
            ["algo", "rest"]
        );
        // Not cancelling: still refused.
        let u: Units = [("algo".to_string(), units(&[("BTC", 1.0), ("GOLD", 0.25)]))].into();
        assert!(!measure(&b, &risk, &prices(), &u).unmeasured.is_empty());
    }

    #[test]
    fn two_strategies_on_one_factor() {
        // +0.8 BTC in the book: `trend` +1.2, `carry` -0.4, at 50,000.
        let b = book(
            &[holding("hyperliquid", "BTC", Leg::Perp, 0.8, None)],
            &prices(),
            &Assets::default(),
        );
        let risk = btc_risk(&b);
        let u: Units = [
            ("trend".to_string(), units(&[("BTC", 1.2)])),
            ("carry".to_string(), units(&[("BTC", -0.4)])),
        ]
        .into();
        let s = measure(&b, &risk, &prices(), &u);
        let var = risk.unwrap().var_99_usd;
        let by = |n: &str| s.rows.iter().find(|r| r.strategy == n).unwrap().clone();
        let near = |a: f64, b: f64| (a - b).abs() < 1e-6 * b.abs().max(1.0);
        assert!(near(by("trend").var_alone_usd, 1.5 * var));
        assert!(near(by("carry").var_alone_usd, 0.5 * var));
        assert!(near(by("trend").var_share_usd, 1.5 * var));
        assert!(near(by("carry").var_share_usd, -0.5 * var));
        assert!(near(by("trend").share_pct, 150.0));
        assert_eq!(s.unattributed, None);
        assert!(near(s.diversification_usd.unwrap(), var));
    }

    #[test]
    fn one_strategy_on_two_venues_nets() {
        // `basis`: 1 BTC spot on Hyperliquid, short 1 BTC-PERP on Derive.
        let b = book(
            &[
                holding("hyperliquid", "BTC", Leg::Spot, 1.0, None),
                holding("derive-xyz", "BTC-PERP", Leg::Perp, -1.0, Some(1.0)),
            ],
            &prices(),
            &Assets::default(),
        );
        let mut u = Units::new();
        // Summed across the two accounts' drill-downs.
        add(
            &mut u,
            [("basis".to_string(), units(&[("BTC", 1.0)]))].into(),
        );
        add(
            &mut u,
            [("basis".to_string(), units(&[("BTC", -1.0)]))].into(),
        );
        let s = measure(&b, &btc_risk(&b), &prices(), &u);
        assert_eq!(s.rows.len(), 1);
        assert_eq!(s.rows[0].var_alone_usd, 0.0);
    }

    #[test]
    fn a_position_read_between_two_reads_is_unattributed_and_shares_still_sum() {
        let b = book(
            &[holding("hyperliquid", "BTC", Leg::Perp, 1.1, None)],
            &prices(),
            &Assets::default(),
        );
        let risk = btc_risk(&b);
        let u: Units = [("trend".to_string(), units(&[("BTC", 1.0)]))].into();
        let s = measure(&b, &risk, &prices(), &u);
        let rest = s.unattributed.clone().unwrap();
        assert!((rest.exposure_usd["BTC"] - 5_000.0).abs() < 1e-6);
        let sum = s.rows[0].var_share_usd + rest.var_share_usd;
        let var = risk.unwrap().var_99_usd;
        assert!((sum - var).abs() < 1e-6 * var, "{sum} != {var}");
    }

    #[test]
    fn an_unmeasured_book_or_strategy_states_no_figures_and_names_why() {
        let b = book(
            &[holding("hyperliquid", "BTC", Leg::Perp, 1.0, None)],
            &prices(),
            &Assets::default(),
        );
        let u: Units = [
            ("trend".to_string(), units(&[("BTC", 1.0)])),
            (
                "mm".to_string(),
                Err(vec![Unmeasured::new(
                    "x",
                    "its venue states no delta for it",
                )]),
            ),
        ]
        .into();
        let s = measure(&b, &btc_risk(&b), &prices(), &u);
        assert!(s.rows.is_empty() && s.diversification_usd.is_none());
        assert_eq!(s.unmeasured[0].why, "its venue states no delta for it");
        let failed: Result<Risk, Vec<Unmeasured>> = Err(vec![Unmeasured::new(
            "NVDA",
            "no daily history for this factor",
        )]);
        let u: Units = [("trend".to_string(), units(&[("BTC", 1.0)]))].into();
        let s = measure(&b, &failed, &prices(), &u);
        assert!(s.rows.is_empty());
        assert_eq!(s.unmeasured[0].what, "NVDA");
    }
}
