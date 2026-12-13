//! **The book, netted by factor** (`book-risk`, design D2; `extend-book-risk`
//! D1–D3).
//!
//! Every holding of every venue galata-markets serves becomes units of its
//! risk factor, its underlying:
//!
//! - **Hyperliquid**, a perpetual: the factor is its ticker, `BTC`, or the
//!   HIP-3 name without its dex (`xyz:NVDA` is served as ticker `NVDA`, dex
//!   `xyz`); its units are its signed size.
//! - **Derive**, any instrument: the factor is the name's first field —
//!   `BTC-PERP` and `BTC-20261225-60000-P` are both `BTC` — and its units are
//!   its amount times the venue's stated delta, which Derive states **per
//!   contract** (measured 2026-11-28: a perpetual states delta 1.0 whatever its
//!   amount, a put the delta of one put; `design/measured.md`).
//! - **A spot balance or collateral asset**, on any venue: the factor is the
//!   asset's name through [`Assets`] (an alias values `UBTC` as `BTC`; a
//!   stablecoin has none and is listed apart); its units are its amount.
//!
//! A holding's exposure is its units times its factor's price in USD. Units
//! on one factor sum across holdings and venues: a hedge across venues nets.
//! Gross exposure is summed over the holdings **before** netting, so a large
//! hedged book still shows its size. The basis breakdown is the same fold by
//! leg, so a factor's net is, by construction, the exposure the VaR uses.
//!
//! A holding that cannot be valued — a factor that cannot be read from its
//! name, a Derive position without a delta, a factor with no price, a token
//! borrowed — is not guessed: it is a reason the book is unmeasured, naming
//! it.

use std::collections::BTreeMap;

use galata_quant::valuation;

use crate::assets::Assets;

// What a holding is a holding of is galata-book's, shared with galata-markets
// (`consolidate-valuation`); re-exported where galata-risk has always named it.
pub use galata_book::holdings::{Holding, Leg, Unmeasured, factor, units};

/// One holding's part of its factor, as the breakdown states it.
#[derive(Debug, Clone, PartialEq)]
pub struct LegValue {
    pub venue: String,
    pub account: String,
    pub instrument: String,
    pub leg: Leg,
    /// Signed units of the factor.
    pub units: f64,
    /// Its exposure, USD.
    pub usd: f64,
}

/// One factor's exposure by leg (`extend-book-risk` D1).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Breakdown {
    pub spot_usd: f64,
    pub perp_usd: f64,
    pub options_usd: f64,
    /// Each holding, in the order read.
    pub legs: Vec<LegValue>,
}

impl Breakdown {
    /// Spot, perpetual and options' delta together.
    pub fn net_usd(&self) -> f64 {
        self.spot_usd + self.perp_usd + self.options_usd
    }
}

/// A stablecoin held: listed, with no price risk.
#[derive(Debug, Clone, PartialEq)]
pub struct Stable {
    pub venue: String,
    pub account: String,
    pub asset: String,
    pub amount: f64,
}

/// The book: each factor's netted exposure, the gross, its breakdown, the
/// stablecoins, and what could not be valued.
#[derive(Debug, Clone, PartialEq)]
pub struct Book {
    /// Factor → netted exposure in USD, for every factor that could be valued.
    pub exposures: BTreeMap<String, f64>,
    /// Σ|exposure| over holdings before netting; `None` when a holding
    /// could not be valued.
    pub gross_usd: Option<f64>,
    /// **The book's net exposure** (`book-risk`): every factor's netted
    /// exposure summed, signed, positive when the book is long. Stated
    /// whether or not the VaR is measured; `None`, as the gross is, while a
    /// holding could not be valued.
    pub net_usd: Option<f64>,
    /// Factor → its exposure by leg; `net_usd` equals `exposures[factor]`.
    pub breakdown: BTreeMap<String, Breakdown>,
    /// The stablecoins held.
    pub stablecoins: Vec<Stable>,
    /// What could not be valued, and why.
    pub unmeasured: Vec<Unmeasured>,
}

/// The book from its holdings, each factor's price in USD, and the asset
/// names: each holding named by galata-book, valued by galata-quant
/// (`consolidate-valuation`).
pub fn book(holdings: &[Holding], prices: &BTreeMap<String, f64>, assets: &Assets) -> Book {
    let mut stablecoins = Vec::new();
    let mut unmeasured = Vec::new();
    // Each holding named, in the order read.
    let mut named: Vec<(&Holding, valuation::Held)> = Vec::new();
    for h in holdings {
        match galata_book::holdings::to_quant(h, assets) {
            Ok(Some(held)) => named.push((h, held)),
            Ok(None) if h.leg == Leg::Spot => stablecoins.push(Stable {
                venue: h.venue.clone(),
                account: h.account.clone(),
                asset: h.instrument.clone(),
                amount: h.amount,
            }),
            // A stablecoin borrowed carries no price risk.
            Ok(None) => {}
            Err(why) => unmeasured.push(why),
        }
    }
    let held: Vec<valuation::Held> = named.iter().map(|(_, held)| held.clone()).collect();
    let e = valuation::exposure(&held, prices);
    unmeasured.extend(
        e.unvalued
            .iter()
            .map(|u| Unmeasured::new(u.what.clone(), u.why.clone())),
    );
    unmeasured.sort();
    // The valued holdings, in the order read: those whose factor is priced.
    let mut valued = e.valued.iter();
    let mut breakdown: BTreeMap<String, Breakdown> = BTreeMap::new();
    for (h, held) in &named {
        if !prices.contains_key(&held.factor) {
            continue;
        }
        let v = valued.next().expect("one value per priced holding");
        let b = breakdown.entry(held.factor.clone()).or_default();
        b.legs.push(LegValue {
            venue: h.venue.clone(),
            account: h.account.clone(),
            instrument: h.instrument.clone(),
            leg: h.leg,
            units: v.held.units,
            usd: v.usd,
        });
    }
    for (factor, legs) in &e.by_factor {
        let b = breakdown.entry(factor.clone()).or_default();
        b.spot_usd = legs.spot;
        b.perp_usd = legs.perp;
        b.options_usd = legs.options;
    }
    let exposures = e
        .by_factor
        .iter()
        .map(|(f, legs)| (f.clone(), legs.net))
        .collect();
    // No gross while anything is unvalued, named or priced.
    let gross_usd = e.gross.filter(|_| unmeasured.is_empty());
    let net_usd = unmeasured
        .is_empty()
        .then(|| e.by_factor.values().map(|legs| legs.net).sum());
    Book {
        exposures,
        gross_usd,
        net_usd,
        breakdown,
        stablecoins,
        unmeasured,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hl(instrument: &str, amount: f64) -> Holding {
        Holding {
            venue: "hyperliquid".into(),
            account: "acct".into(),
            instrument: instrument.into(),
            amount,
            ..Default::default()
        }
    }

    fn spot(venue: &str, asset: &str, amount: f64) -> Holding {
        Holding {
            venue: venue.into(),
            account: "a".into(),
            instrument: asset.into(),
            leg: Leg::Spot,
            amount,
            ..Default::default()
        }
    }

    fn derive(instrument: &str, amount: f64, delta: Option<f64>) -> Holding {
        Holding {
            venue: "derive-xyz".into(),
            account: "sub1".into(),
            instrument: instrument.into(),
            leg: if instrument.ends_with("-PERP") {
                Leg::Perp
            } else {
                Leg::Option
            },
            amount,
            delta,
            ..Default::default()
        }
    }

    fn prices() -> BTreeMap<String, f64> {
        [
            ("BTC".to_string(), 90_000.0),
            ("ETH".to_string(), 1_600.0),
            ("NVDA".to_string(), 180.0),
            ("HYPE".to_string(), 40.0),
        ]
        .into()
    }

    fn of(holdings: &[Holding]) -> Book {
        book(holdings, &prices(), &Assets::default())
    }

    #[test]
    fn a_hedge_across_venues_nets_and_gross_counts_both() {
        let b = of(&[hl("BTC", 2.0), derive("BTC-PERP", -0.5, Some(1.0))]);
        assert_eq!(b.exposures["BTC"], 1.5 * 90_000.0);
        assert_eq!(b.gross_usd, Some(2.5 * 90_000.0));
        assert!(b.unmeasured.is_empty());
    }

    #[test]
    fn the_net_exposure_sums_every_factor_signed() {
        // book-risk: "A book long on balance" (+10,000 −4,000 +2,000 → +8,000).
        let long = book(
            &[hl("A", 10_000.0), hl("B", -4_000.0), hl("C", 2_000.0)],
            &[("A", 1.0), ("B", 1.0), ("C", 1.0)]
                .into_iter()
                .map(|(f, p)| (f.to_string(), p))
                .collect(),
            &Assets::default(),
        );
        assert_eq!(long.net_usd, Some(8_000.0));
        // A short book is negative.
        let short = of(&[hl("BTC", -1.0), hl("ETH", 2.0)]);
        assert_eq!(short.net_usd, Some(-90_000.0 + 3_200.0));
        // A holding that cannot be valued withholds it, as it does the gross.
        let unvalued = of(&[hl("BTC", 1.0), hl("SOL", 3.0)]);
        assert_eq!(unvalued.net_usd, None);
    }

    #[test]
    fn an_option_counts_by_its_delta_per_contract() {
        // Per contract: a short put of 10 contracts at delta −0.3 is long 3 ETH.
        let b = of(&[derive("ETH-20261225-2000-P", -10.0, Some(-0.3))]);
        assert!((b.exposures["ETH"] - 3.0 * 1_600.0).abs() < 1e-9);
    }

    #[test]
    fn a_hip3_market_is_its_ticker_without_the_dex() {
        let a = Assets::default();
        assert_eq!(factor(&hl("xyz:NVDA", 1.0), &a).unwrap().unwrap(), "NVDA");
        assert_eq!(factor(&hl("NVDA", 1.0), &a).unwrap().unwrap(), "NVDA");
    }

    #[test]
    fn what_cannot_be_valued_is_named_and_withholds_the_gross() {
        let b = of(&[
            hl("BTC", 1.0),
            derive("ETH-20261225-2000-P", -10.0, None),
            hl("SOL", 3.0),
        ]);
        assert_eq!(b.gross_usd, None);
        assert_eq!(
            b.unmeasured,
            vec![
                Unmeasured::new(
                    "derive-xyz/sub1 ETH-20261225-2000-P",
                    "its venue states no delta for it"
                ),
                Unmeasured::new("hyperliquid/acct SOL", "no price for its factor SOL"),
            ]
        );
        assert_eq!(
            b.exposures["BTC"], 90_000.0,
            "what could be valued still is"
        );
    }

    #[test]
    fn a_venue_never_seen_before_is_in_the_book() {
        let other = Holding {
            venue: "someday-dex".into(),
            account: "a".into(),
            instrument: "ETH".into(),
            amount: 1.0,
            ..Default::default()
        };
        assert_eq!(of(&[other]).exposures["ETH"], 1_600.0);
    }

    #[test]
    fn spot_beside_a_perpetual_adds_to_it() {
        let b = of(&[spot("hyperliquid", "HYPE", 100.0), hl("HYPE", 50.0)]);
        assert_eq!(b.exposures["HYPE"], 150.0 * 40.0);
        assert_eq!(b.gross_usd, Some(150.0 * 40.0));
    }

    #[test]
    fn derive_collateral_in_a_token_is_a_holding() {
        let b = of(&[spot("derive-xyz", "ETH", 2.0)]);
        assert_eq!(b.exposures["ETH"], 2.0 * 1_600.0);
    }

    #[test]
    fn a_token_with_no_price_is_named() {
        let b = of(&[spot("hyperliquid", "PURR", 10.0)]);
        assert_eq!(
            b.unmeasured,
            vec![Unmeasured::new(
                "hyperliquid/a PURR",
                "no price for its factor PURR"
            )]
        );
        assert_eq!(b.gross_usd, None);
    }

    #[test]
    fn a_derive_spot_instrument_is_its_first_field() {
        let b = of(&[spot("derive-xyz", "ETH-USDC", 1.5)]);
        assert_eq!(b.breakdown["ETH"].spot_usd, 1.5 * 1_600.0);
    }

    #[test]
    fn usdc_is_listed_and_changes_no_exposure() {
        let b = of(&[spot("derive-xyz", "USDC", 5_000.0), hl("BTC", 1.0)]);
        assert_eq!(
            b.stablecoins,
            vec![Stable {
                venue: "derive-xyz".into(),
                account: "a".into(),
                asset: "USDC".into(),
                amount: 5_000.0,
            }]
        );
        assert_eq!(b.exposures.len(), 1);
        assert_eq!(b.gross_usd, Some(90_000.0));
        assert!(b.unmeasured.is_empty());
    }

    #[test]
    fn a_negative_total_is_a_short_holding() {
        let b = of(&[spot("hyperliquid", "HYPE", -10.0)]);
        assert_eq!(b.exposures["HYPE"], -400.0);
        assert_eq!(b.breakdown["HYPE"].spot_usd, -400.0);
    }

    #[test]
    fn an_alias_values_a_wrapped_token_as_its_underlying() {
        let assets = Assets::parse(Some(
            &toml::from_str("aliases = { UBTC = \"BTC\" }").unwrap(),
        ))
        .unwrap();
        let b = book(&[spot("hyperliquid", "UBTC", 0.5)], &prices(), &assets);
        assert_eq!(b.exposures["BTC"], 45_000.0);
    }

    #[test]
    fn a_borrowed_token_is_named_and_a_borrowed_stablecoin_is_not() {
        let borrow = |asset: &str| Holding {
            leg: Leg::Borrow,
            ..spot("hyperliquid", asset, 10.0)
        };
        let b = of(&[borrow("HYPE"), borrow("USDC")]);
        assert_eq!(b.unmeasured.len(), 1);
        assert_eq!(b.unmeasured[0].what, "hyperliquid/a HYPE");
        assert!(b.unmeasured[0].why.contains("borrowed"));
    }

    #[test]
    fn the_breakdown_states_each_leg_and_their_net() {
        // Spot and perpetual on one ticker.
        let b = of(&[spot("hyperliquid", "HYPE", 100.0), hl("HYPE", 50.0)]);
        let h = &b.breakdown["HYPE"];
        assert_eq!(
            (h.spot_usd, h.perp_usd, h.options_usd),
            (4_000.0, 2_000.0, 0.0)
        );
        assert_eq!(h.net_usd(), 6_000.0);
        assert_eq!(h.legs.len(), 2);
        // Options against a perpetual, at an ETH mark of 2,000.
        let mut p = prices();
        p.insert("ETH".into(), 2_000.0);
        let b = book(
            &[
                derive("ETH-PERP", 1.0, Some(1.0)),
                derive("ETH-20261225-2000-P", -2.0, Some(0.4)),
            ],
            &p,
            &Assets::default(),
        );
        let e = &b.breakdown["ETH"];
        assert_eq!((e.spot_usd, e.perp_usd), (0.0, 2_000.0));
        assert!((e.options_usd + 1_600.0).abs() < 1e-9);
        assert!((e.net_usd() - 400.0).abs() < 1e-9);
    }

    #[test]
    fn each_factors_net_is_the_exposure_the_var_uses() {
        // A property over a spread of books: the breakdown and the netting
        // are one fold, so they cannot disagree.
        let shapes: Vec<Vec<Holding>> = (0..50)
            .map(|k| {
                let x = k as f64 - 25.0;
                vec![
                    hl("BTC", x / 10.0),
                    spot("hyperliquid", "HYPE", x * 3.0),
                    hl("HYPE", -x),
                    derive("ETH-PERP", x / 7.0, Some(1.0)),
                    derive("ETH-20261225-2000-C", -x, Some(0.37)),
                    spot("derive-xyz", "ETH", (k % 3) as f64),
                    spot("derive-xyz", "USDC", 1_000.0),
                ]
            })
            .collect();
        for holdings in shapes {
            let b = of(&holdings);
            assert_eq!(
                b.breakdown.keys().collect::<Vec<_>>(),
                b.exposures.keys().collect::<Vec<_>>()
            );
            for (f, e) in &b.exposures {
                assert!(
                    (b.breakdown[f].net_usd() - e).abs() <= 1e-9 * e.abs().max(1.0),
                    "{f}"
                );
            }
        }
    }
}
