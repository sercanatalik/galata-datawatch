//! **A paper account measured as a book of its own** (`add-strategy-risk`,
//! design D4, `strategy-risk`).
//!
//! Its holdings (each option's delta from its pricing), Σ fitted over its own
//! factors, its strategies within it, and no limits: published under
//! `risk.paper.<alias>.figures` and never folded into the real book. Paper
//! states no greeks beyond the pricing's delta, so the options' gamma and
//! vega figures are empty, not unmeasured.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::assets::Assets;
use crate::book;
use crate::book::{Holding, Leg};
use crate::markets::OptionQuote;
use crate::measure::{self, Daily};
use crate::message;
use crate::nonlinear;
use crate::strategies::{self, Units};

/// A paper option's delta per contract, from its pricing: the drill-down's
/// source, so both name it alike.
pub fn with_deltas(holdings: &[Holding], quotes: &BTreeMap<String, OptionQuote>) -> Vec<Holding> {
    holdings
        .iter()
        .cloned()
        .map(|mut h| {
            if h.leg == Leg::Option {
                h.delta = quotes.get(&h.instrument).and_then(|q| q.delta);
            }
            h
        })
        .collect()
}

/// What one paper account's measurement is made from.
pub struct Inputs<'a> {
    pub alias: &'a str,
    pub holdings: &'a [Holding],
    pub prices: &'a BTreeMap<String, f64>,
    pub assets: &'a Assets,
    /// Each held factor's daily closes.
    pub history: &'a BTreeMap<String, Vec<Daily>>,
    /// Its strategies' units, from its drill-down.
    pub units: &'a Units,
    pub now_micros: i64,
    pub code: &'a str,
    pub vega_shock_points: f64,
}

/// **The measurement published for a paper account.**
pub fn measurement(i: &Inputs) -> Value {
    let b = book::book(i.holdings, i.prices, i.assets);
    let held: BTreeMap<String, Vec<Daily>> = b
        .exposures
        .keys()
        .filter_map(|f| i.history.get(f).map(|h| (f.clone(), h.clone())))
        .collect();
    let risk = measure::risk(&b, &held);
    let no_options = measure::options(&[], i.prices, i.assets, None, i.vega_shock_points);
    let no_option_risk = nonlinear::measure(&nonlinear::Inputs {
        holdings: &[],
        prices: i.prices,
        assets: i.assets,
        quotes: &BTreeMap::new(),
        references: &BTreeMap::new(),
        shocks: &[],
        expiries_shown: nonlinear::EXPIRIES_SHOWN,
        now_micros: i.now_micros,
    });
    let mut m = message::figures(
        i.now_micros,
        i.code,
        &b,
        &risk,
        &no_options,
        &no_option_risk,
        &[],
    );
    m["account"] = json!(format!("paper/{}", i.alias));
    message::add_strategies(&mut m, &strategies::measure(&b, &risk, i.prices, i.units));
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_795_900_000_000_000;
    const DAY: i64 = 86_400_000_000;

    fn walk(seed: u64, start: f64) -> Vec<Daily> {
        let mut state = seed;
        let mut price = start;
        (0..120)
            .map(|k| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                price *= 1.0 + 0.02 * (((state >> 33) % 2001) as f64 / 1000.0 - 1.0);
                Daily {
                    start: NOW - (120 - k) * DAY,
                    close: price,
                }
            })
            .collect()
    }

    fn eth(amount: f64) -> Holding {
        Holding {
            venue: "hyperliquid".into(),
            account: "algo-mm".into(),
            underlying: Some("ETH".into()),
            instrument: "ETH".into(),
            leg: Leg::Perp,
            amount,
            ..Default::default()
        }
    }

    fn inputs<'a>(
        holdings: &'a [Holding],
        prices: &'a BTreeMap<String, f64>,
        assets: &'a Assets,
        history: &'a BTreeMap<String, Vec<Daily>>,
        units: &'a Units,
    ) -> Inputs<'a> {
        Inputs {
            alias: "algo-mm",
            holdings,
            prices,
            assets,
            history,
            units,
            now_micros: NOW,
            code: "test",
            vega_shock_points: 5.0,
        }
    }

    #[test]
    fn an_algos_account_is_its_strategys_var() {
        let holdings = [eth(2.0)];
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 3_000.0)].into();
        let history: BTreeMap<String, Vec<Daily>> = [("ETH".to_string(), walk(2, 3_000.0))].into();
        let units: Units = [("mm".to_string(), Ok([("ETH".to_string(), 2.0)].into()))].into();
        let m = measurement(&inputs(
            &holdings,
            &prices,
            &Assets::default(),
            &history,
            &units,
        ));
        let var = m["var_99_usd"].as_f64().unwrap();
        assert!(var > 0.0);
        let mm = &m["strategies"][0];
        assert_eq!(mm["strategy"], "mm");
        let near = |x: &Value| (x.as_f64().unwrap() - var).abs() < 1e-9 * var;
        assert!(
            near(&mm["var_alone_usd"]) && near(&mm["var_share_usd"]),
            "{m}"
        );
        assert_eq!(m["account"], "paper/algo-mm");
        assert_eq!(m["limits"], json!({}), "a paper account has no limits");
        assert_eq!(m["unattributed"], Value::Null);
    }

    #[test]
    fn a_paper_option_takes_its_delta_from_pricing_and_without_one_is_unmeasured() {
        let call = Holding {
            venue: "derive-xyz".into(),
            account: "algo-mm".into(),
            underlying: Some("ETH".into()),
            instrument: "ETH-20261225-2000-C".into(),
            leg: Leg::Option,
            amount: -3.0,
            ..Default::default()
        };
        let quote = OptionQuote {
            iv: 0.6,
            forward: 3_000.0,
            at_micros: NOW,
            mark: Some(1_000.0),
            delta: Some(0.4),
        };
        let priced = with_deltas(
            std::slice::from_ref(&call),
            &[("ETH-20261225-2000-C".to_string(), quote)].into(),
        );
        assert_eq!(priced[0].delta, Some(0.4));
        // Without a pricing, no delta: the account is unmeasured, named.
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 3_000.0)].into();
        let history: BTreeMap<String, Vec<Daily>> = [("ETH".to_string(), walk(2, 3_000.0))].into();
        let units: Units = [("mm".to_string(), Ok(BTreeMap::new()))].into();
        let holdings = with_deltas(&[call], &BTreeMap::new());
        let m = measurement(&inputs(
            &holdings,
            &prices,
            &Assets::default(),
            &history,
            &units,
        ));
        assert!(m["var_99_usd"].is_null() || m["gross_usd"].is_null(), "{m}");
        assert_eq!(
            m["unmeasured"][0]["why"],
            "its venue states no delta for it"
        );
        assert_eq!(m["strategies"], json!([]));
    }
}
