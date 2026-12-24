//! Factor units from product terms and token balances.

use galata_quant::valuation;

use crate::assets::{Assets, Kind};

/// How a holding is held, for the basis breakdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum Leg {
    /// A spot balance or a collateral asset.
    Spot,
    /// A perpetual.
    #[default]
    Perp,
    /// An option, counted by its delta.
    Option,
    /// A token borrowed: not counted until its statement is measured
    /// (`extend-book-risk` D2).
    Borrow,
}

impl Leg {
    /// `spot`, `perp`, `option`, `borrow`, as published.
    pub fn word(self) -> &'static str {
        match self {
            Leg::Spot => "spot",
            Leg::Perp => "perp",
            Leg::Option => "option",
            Leg::Borrow => "borrow",
        }
    }
}

/// One holding, as galata-markets served it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Holding {
    /// Reference underlying for a contract. Token balances use the asset table.
    pub underlying: Option<String>,
    /// Required to request pricing for an option.
    pub option: Option<galata_wire::booking::OptionTerms>,
    /// `hyperliquid`, `derive-xyz`, or any venue galata-markets serves.
    pub venue: String,
    /// The account's alias.
    pub account: String,
    /// The instrument as the venue names it, or the asset for a spot holding.
    pub instrument: String,
    /// How it is held.
    pub leg: Leg,
    /// Signed units of the instrument.
    pub amount: f64,
    /// The venue-stated delta per unit, where the venue states greeks.
    pub delta: Option<f64>,
    /// The venue-stated gamma per unit, per USD of the underlying.
    pub gamma: Option<f64>,
    /// The venue-stated vega per unit, USD per volatility point.
    pub vega: Option<f64>,
    /// The venue-stated theta per unit, USD per day (`option-risk`).
    pub theta: Option<f64>,
}

impl Holding {
    /// `venue/account instrument`, as a reason names it.
    pub fn name(&self) -> String {
        format!("{}/{} {}", self.venue, self.account, self.instrument)
    }
}

/// Why something could not be measured, naming it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Unmeasured {
    /// The position or factor.
    pub what: String,
    /// Why.
    pub why: String,
}

impl Unmeasured {
    pub fn new(what: impl Into<String>, why: impl Into<String>) -> Unmeasured {
        Unmeasured {
            what: what.into(),
            why: why.into(),
        }
    }
}

/// A token is identified by its asset. Derivatives require reference data.
pub fn factor(h: &Holding, assets: &Assets) -> Result<Option<String>, Unmeasured> {
    let raw = match h.leg {
        Leg::Spot | Leg::Borrow => {
            match assets.kind(h.underlying.as_deref().unwrap_or(&h.instrument)) {
                Kind::Stablecoin => return Ok(None),
                Kind::Factor(f) => f,
            }
        }
        Leg::Perp | Leg::Option => h.underlying.clone().unwrap_or_default(),
    };
    if raw.is_empty() {
        return Err(Unmeasured::new(h.name(), "missing reference underlying"));
    }
    Ok(Some(raw))
}

/// A holding's signed units of its factor, or why it has none.
pub fn units(h: &Holding) -> Result<f64, Unmeasured> {
    match h.leg {
        Leg::Borrow => Err(Unmeasured::new(
            h.name(),
            "a borrowed token: how the venue states a borrow is not yet measured",
        )),
        Leg::Spot | Leg::Perp => Ok(h.amount),
        Leg::Option => match h.delta.filter(|d| d.is_finite()) {
            Some(d) => Ok(h.amount * d),
            None => Err(Unmeasured::new(
                h.name(),
                "its venue states no delta for it",
            )),
        },
    }
}

/// **A holding as galata-quant values it**: its factor, leg and units, or
/// `None` for a stablecoin, or why it cannot be named.
pub fn to_quant(h: &Holding, assets: &Assets) -> Result<Option<valuation::Held>, Unmeasured> {
    let Some(factor) = factor(h, assets)? else {
        return Ok(None);
    };
    let units = units(h)?;
    Ok(Some(valuation::Held {
        what: h.name(),
        factor,
        leg: match h.leg {
            Leg::Spot => valuation::Leg::Spot,
            Leg::Option => valuation::Leg::Option,
            // A borrow is refused by `units` before it gets here.
            Leg::Perp | Leg::Borrow => valuation::Leg::Perp,
        },
        units,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn on(venue: &str, instrument: &str, leg: Leg, amount: f64, delta: Option<f64>) -> Holding {
        Holding {
            venue: venue.into(),
            account: "synthetic".into(),
            instrument: instrument.into(),
            underlying: match instrument {
                "BTC-PERP" | "BTC-20261225-60000-P" => Some("BTC".into()),
                "xyz:NVDA" => Some("NVDA".into()),
                _ => None,
            },
            leg,
            amount,
            delta,
            ..Default::default()
        }
    }

    fn assets() -> Assets {
        let table: toml::Table = toml::from_str("aliases = { UBTC = \"BTC\" }").unwrap();
        Assets::parse(Some(&table)).unwrap()
    }

    fn named(h: &Holding) -> valuation::Held {
        to_quant(h, &assets()).unwrap().unwrap()
    }

    #[test]
    fn a_derive_perpetual_is_its_underlying() {
        let h = named(&on("derive-xyz", "BTC-PERP", Leg::Perp, -0.5, Some(1.0)));
        assert_eq!(
            (h.factor.as_str(), h.leg, h.units),
            ("BTC", valuation::Leg::Perp, -0.5)
        );
    }

    #[test]
    fn a_put_is_its_amount_times_its_delta_per_contract() {
        let h = named(&on(
            "derive-xyz",
            "BTC-20261225-60000-P",
            Leg::Option,
            -10.0,
            Some(-0.3),
        ));
        assert_eq!(h.factor, "BTC");
        assert_eq!(h.leg, valuation::Leg::Option);
        assert!((h.units - 3.0).abs() < 1e-12);
        // Without a delta, it is named, not guessed.
        let undelta = on(
            "derive-xyz",
            "BTC-20261225-60000-P",
            Leg::Option,
            -10.0,
            None,
        );
        assert_eq!(
            to_quant(&undelta, &assets()).unwrap_err().why,
            "its venue states no delta for it"
        );
    }

    #[test]
    fn a_hip3_market_is_its_ticker_without_the_dex() {
        let h = named(&on("hyperliquid", "xyz:NVDA", Leg::Perp, 4.0, None));
        assert_eq!((h.factor.as_str(), h.units), ("NVDA", 4.0));
    }

    #[test]
    fn a_wrapped_token_is_its_underlying_and_a_stablecoin_has_no_factor() {
        let h = named(&on("hyperliquid", "UBTC", Leg::Spot, 0.5, None));
        assert_eq!((h.factor.as_str(), h.leg), ("BTC", valuation::Leg::Spot));
        let usdc = on("hyperliquid", "USDC", Leg::Spot, 1_000.0, None);
        assert_eq!(to_quant(&usdc, &assets()).unwrap(), None);
    }

    #[test]
    fn an_unreadable_name_is_named_as_unvalued() {
        let h = on("hyperliquid", "@107", Leg::Perp, 1.0, None);
        assert_eq!(
            to_quant(&h, &assets()).unwrap_err().why,
            "missing reference underlying"
        );
        let borrowed = on("hyperliquid", "HYPE", Leg::Borrow, -5.0, None);
        assert!(to_quant(&borrowed, &assets()).is_err());
    }
}
