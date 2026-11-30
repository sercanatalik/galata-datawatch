//! **What a holding is a holding of** (`holding-factors`; moved from
//! galata-risk's `book.rs` by `consolidate-valuation`).
//!
//! Every holding of every venue becomes units of its risk factor, its
//! underlying:
//!
//! - **Hyperliquid**, a perpetual: the factor is its ticker, or the HIP-3 name
//!   without its dex (`xyz:NVDA` is `NVDA`); its units are its signed size.
//! - **Derive**, any instrument: the factor is the name's first field —
//!   `BTC-PERP` and `BTC-20261225-60000-P` are both `BTC` — and its units are
//!   its amount times the venue's stated delta, which Derive states **per
//!   contract** (a perpetual states delta 1.0 whatever its amount).
//! - **A spot balance or collateral asset**, on any venue: the factor is the
//!   asset's name through [`Assets`] (an alias values `UBTC` as `BTC`; a
//!   stablecoin has none).
//!
//! A holding that cannot be named — a factor that cannot be read from its
//! name, a Derive position without a delta, a token borrowed — is not
//! guessed: it is an [`Unmeasured`], naming it. [`to_quant`] is the one place
//! a holding becomes galata-quant's input to value.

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

/// The venues whose positions carry their units as greeks: an amount of the
/// instrument is not an amount of the underlying.
fn states_greeks(venue: &str) -> bool {
    venue.starts_with("derive")
}

/// A holding's factor, `None` for a stablecoin, or why it has none.
pub fn factor(h: &Holding, assets: &Assets) -> Result<Option<String>, Unmeasured> {
    let raw = match h.leg {
        // A Derive spot instrument (`ETH-USDC`) is named as its positions are.
        Leg::Spot if states_greeks(&h.venue) && h.instrument.contains('-') => {
            h.instrument.split('-').next().unwrap_or("").to_string()
        }
        Leg::Spot | Leg::Borrow => match assets.kind(&h.instrument) {
            Kind::Stablecoin => return Ok(None),
            Kind::Factor(f) => f,
        },
        _ if states_greeks(&h.venue) => h.instrument.split('-').next().unwrap_or("").to_string(),
        // A HIP-3 name may still carry its dex prefix: `xyz:NVDA` is NVDA.
        _ => h.instrument.rsplit(':').next().unwrap_or("").to_string(),
    };
    if raw.is_empty() || !raw.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(Unmeasured::new(
            h.name(),
            "its risk factor cannot be read from its name",
        ));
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
        Leg::Spot => Ok(h.amount),
        _ if states_greeks(&h.venue) => match h.delta {
            Some(d) => Ok(h.amount * d),
            None => Err(Unmeasured::new(
                h.name(),
                "its venue states no delta for it",
            )),
        },
        _ => Ok(h.amount),
    }
}

/// **Whether an instrument's name is an option's**: Derive's
/// `UNDERLYING-YYYYMMDD-STRIKE-C|P` (moved from galata-markets' valuation).
pub fn is_option_name(name: &str) -> bool {
    let parts: Vec<&str> = name.split('-').collect();
    matches!(parts[..], [_, date, _, right]
        if date.len() == 8
            && date.chars().all(|c| c.is_ascii_digit())
            && matches!(right, "C" | "P"))
}

/// **Where a paper account's instrument trades**: paper fills and positions
/// name no instrument venue, so it is read from the name: an option or a
/// `-PERP` is Derive's, spot is Robinhood Crypto's, anything else a
/// Hyperliquid perpetual (`add-strategy-risk`, moved from galata-markets so
/// galata-risk names a paper holding as the drill-down does).
pub fn paper_venue(instrument: &str, leg: Leg) -> &'static str {
    match leg {
        Leg::Option => "derive-xyz",
        Leg::Spot => "rh-crypto",
        _ if instrument.ends_with("-PERP") || is_option_name(instrument) => "derive-xyz",
        _ => "hyperliquid",
    }
}

/// **Where a paper row's instrument trades**: the venue the row states
/// (`instrument_venue`, `add-algo-scope`), or, for a row written before rows
/// stated one, [`paper_venue`]'s reading of its name. The same ticker is on
/// more than one venue (`BTC` on Hyperliquid and Robinhood Crypto), which
/// the name alone cannot tell apart.
pub fn stated_paper_venue<'a>(stated: Option<&'a str>, instrument: &str, leg: Leg) -> &'a str {
    stated.unwrap_or_else(|| paper_venue(instrument, leg))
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
    fn an_option_is_known_by_its_name() {
        assert!(is_option_name("ETH-20261225-2000-C"));
        assert!(is_option_name("BTC-20261225-60000-P"));
        for not in [
            "BTC",
            "BTC-PERP",
            "xyz:NVDA",
            "ETH-2026-2000-C",
            "ETH-20261225-2000-X",
        ] {
            assert!(!is_option_name(not), "{not}");
        }
    }

    #[test]
    fn a_paper_instruments_venue_is_read_from_its_name() {
        assert_eq!(
            paper_venue("ETH-20261225-2000-C", Leg::Option),
            "derive-xyz"
        );
        assert_eq!(paper_venue("BTC-PERP", Leg::Perp), "derive-xyz");
        assert_eq!(
            stated_paper_venue(Some("derive-xyz"), "BTC", Leg::Perp),
            "derive-xyz",
            "a stated venue over the name"
        );
        assert_eq!(
            stated_paper_venue(Some("rh-crypto"), "BTC", Leg::Perp),
            "rh-crypto"
        );
        assert_eq!(
            stated_paper_venue(None, "BTC-PERP", Leg::Perp),
            "derive-xyz",
            "an older row, by its name"
        );
        assert_eq!(paper_venue("ETH", Leg::Spot), "rh-crypto");
        assert_eq!(paper_venue("BTC", Leg::Perp), "hyperliquid");
        assert_eq!(paper_venue("xyz:NVDA", Leg::Perp), "hyperliquid");
    }

    #[test]
    fn an_unreadable_name_is_named_as_unvalued() {
        let h = on("hyperliquid", "@107", Leg::Perp, 1.0, None);
        assert_eq!(
            to_quant(&h, &assets()).unwrap_err().why,
            "its risk factor cannot be read from its name"
        );
        let borrowed = on("hyperliquid", "HYPE", Leg::Borrow, -5.0, None);
        assert!(to_quant(&borrowed, &assets()).is_err());
    }
}
