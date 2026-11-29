//! **A holding's exposure, as `book-risk` values one** (`add-strategy-attribution`,
//! design D3): the strategy drill-down states each strategy's exposure by
//! risk factor, and it must never disagree with galata-risk's on the same
//! book. So this follows `book-risk`'s stated rules, and its tests are that
//! spec's own scenarios:
//!
//! ```text
//!   perpetual   signed size × its factor's mark
//!   spot        amount × its factor's mark
//!   option      amount × its venue-stated delta per contract × its factor's mark
//!   stablecoin  no factor, no exposure
//! ```
//!
//! **Pure**: holdings and marks in, legs out. A holding it cannot value is
//! named, never dropped: an option with no delta, a factor with no mark.
//!
//! galata-risk keeps its own implementation for now: it is being reworked,
//! and the two become one module once that lands.

use std::collections::BTreeMap;

use galata_wire::Num;

/// How a holding is held: the three legs `book-risk` states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Leg {
    /// A spot balance or collateral.
    Spot,
    /// A perpetual.
    Perp,
    /// An option, by its delta.
    Options,
}

/// The stablecoins `book-risk` names: no factor, no exposure.
pub const STABLECOINS: [&str; 2] = ["USDC", "USDT0"];

/// What a position on `ticker` is: an option named
/// `UNDERLYING-YYYYMMDD-STRIKE-C|P` is its underlying's, in the options leg;
/// anything else is a perpetual on its own factor.
pub fn position_factor(ticker: &str) -> (String, Leg) {
    let parts: Vec<&str> = ticker.split('-').collect();
    if let [underlying, date, _strike, right] = parts[..]
        && date.len() == 8
        && date.chars().all(|c| c.is_ascii_digit())
        && matches!(right, "C" | "P")
    {
        return (underlying.to_string(), Leg::Options);
    }
    (ticker.to_string(), Leg::Perp)
}

/// The factor a spot balance in `asset` is held on, or `None` for a
/// stablecoin.
pub fn asset_factor(asset: &str) -> Option<String> {
    (!STABLECOINS.contains(&asset)).then(|| asset.to_string())
}

/// Why a holding has no exposure figure.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Unvalued {
    /// The holding, as it is named.
    pub what: String,
    /// Why.
    pub why: String,
}

/// One factor's exposure in USD, by leg, and their net.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct Legs {
    /// Spot balances and collateral.
    pub spot: Num,
    /// Perpetuals.
    pub perp: Num,
    /// Options, by their delta.
    pub options: Num,
    /// The three summed.
    pub net: Num,
}

/// One holding to value.
#[derive(Debug, Clone, PartialEq)]
pub struct Holding {
    /// How it is named where it is unvalued: a ticker, an asset.
    pub what: String,
    /// The risk factor it is held on.
    pub factor: String,
    /// How it is held.
    pub leg: Leg,
    /// Signed size, or amount.
    pub units: Num,
    /// An option's venue-stated delta per contract.
    pub delta: Option<Num>,
}

/// **Each factor's exposure by leg**, given each factor's mark: what cannot be
/// valued is named beside it.
pub fn exposures(
    holdings: &[Holding],
    marks: &BTreeMap<String, Num>,
) -> (BTreeMap<String, Legs>, Vec<Unvalued>) {
    let mut legs: BTreeMap<String, Legs> = BTreeMap::new();
    let mut unvalued = Vec::new();
    for h in holdings {
        let Some(mark) = marks.get(&h.factor) else {
            unvalued.push(Unvalued {
                what: h.what.clone(),
                why: format!("{} has no price", h.factor),
            });
            continue;
        };
        let usd = match h.leg {
            Leg::Spot | Leg::Perp => h.units * mark,
            Leg::Options => match h.delta {
                Some(delta) => h.units * delta * mark,
                None => {
                    unvalued.push(Unvalued {
                        what: h.what.clone(),
                        why: "the option states no delta".into(),
                    });
                    continue;
                }
            },
        };
        let factor = legs.entry(h.factor.clone()).or_default();
        match h.leg {
            Leg::Spot => factor.spot += usd,
            Leg::Perp => factor.perp += usd,
            Leg::Options => factor.options += usd,
        }
        factor.net += usd;
    }
    for l in legs.values_mut() {
        l.spot = l.spot.normalize();
        l.perp = l.perp.normalize();
        l.options = l.options.normalize();
        l.net = l.net.normalize();
    }
    (legs, unvalued)
}

#[cfg(test)]
mod tests {
    //! `book-risk`'s own scenarios, the figures read at the factor's mark.
    use super::*;
    use std::str::FromStr;

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }

    fn perp(factor: &str, units: &str) -> Holding {
        Holding {
            what: factor.into(),
            factor: factor.into(),
            leg: Leg::Perp,
            units: n(units),
            delta: None,
        }
    }

    fn marks(pairs: &[(&str, &str)]) -> BTreeMap<String, Num> {
        pairs.iter().map(|(f, m)| (f.to_string(), n(m))).collect()
    }

    #[test]
    fn a_hedge_across_venues() {
        // +2 BTC on Hyperliquid and −0.5 BTC on Derive: +1.5 BTC at the mark.
        let (legs, unvalued) = exposures(
            &[perp("BTC", "2"), perp("BTC", "-0.5")],
            &marks(&[("BTC", "60000")]),
        );
        assert!(unvalued.is_empty());
        assert_eq!(legs["BTC"].net, n("90000"));
        assert_eq!(legs["BTC"].perp, n("90000"));
    }

    #[test]
    fn spot_beside_a_perpetual() {
        // 100 HYPE of spot and +50 HYPE of perpetual: +150 HYPE.
        let spot = Holding {
            what: "HYPE".into(),
            factor: asset_factor("HYPE").unwrap(),
            leg: Leg::Spot,
            units: n("100"),
            delta: None,
        };
        let (legs, _) = exposures(&[spot, perp("HYPE", "50")], &marks(&[("HYPE", "40")]));
        let hype = &legs["HYPE"];
        assert_eq!(
            (hype.spot, hype.perp, hype.net),
            (n("4000"), n("2000"), n("6000"))
        );
    }

    #[test]
    fn an_option_counts_by_its_delta_and_without_one_is_named() {
        let (factor, leg) = position_factor("ETH-20261225-2000-C");
        assert_eq!((factor.as_str(), leg), ("ETH", Leg::Options));
        let short_call = Holding {
            what: "ETH-20261225-2000-C".into(),
            factor,
            leg,
            units: n("-2"),
            delta: Some(n("0.4")),
        };
        let (legs, _) = exposures(
            std::slice::from_ref(&short_call),
            &marks(&[("ETH", "2000")]),
        );
        assert_eq!(legs["ETH"].options, n("-1600"));
        let undelta = Holding {
            delta: None,
            ..short_call
        };
        let (legs, unvalued) = exposures(&[undelta], &marks(&[("ETH", "2000")]));
        assert!(legs.is_empty());
        assert_eq!(unvalued[0].why, "the option states no delta");
    }

    #[test]
    fn a_stablecoin_has_no_factor_and_a_token_with_no_price_is_named() {
        assert_eq!(asset_factor("USDC"), None);
        assert_eq!(asset_factor("USDT0"), None);
        let token = Holding {
            what: "PURR".into(),
            factor: "PURR".into(),
            leg: Leg::Spot,
            units: n("10"),
            delta: None,
        };
        let (_, unvalued) = exposures(&[token], &marks(&[]));
        assert_eq!(unvalued[0].why, "PURR has no price");
    }

    #[test]
    fn gross_nets_to_zero_on_one_factor() {
        let (legs, _) = exposures(
            &[perp("BTC", "2"), perp("BTC", "-2")],
            &marks(&[("BTC", "60000")]),
        );
        assert_eq!(legs["BTC"].net, Num::ZERO);
        assert_eq!(position_factor("BTC"), ("BTC".to_string(), Leg::Perp));
    }
}
