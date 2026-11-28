//! **The book, netted by factor** (`book-risk`, design D2).
//!
//! Every position of every venue galata-markets serves becomes units of its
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
//!
//! A position's exposure is its units times its factor's price in USD. Units
//! on one factor sum across positions and venues: a hedge across venues nets.
//! Gross exposure is summed over the positions **before** netting, so a large
//! hedged book still shows its size.
//!
//! A position that cannot be valued — a factor that cannot be read from its
//! name, a Derive position without a delta, a factor with no price — is not
//! guessed: it is a reason the book is unmeasured, naming it.

use std::collections::BTreeMap;

/// One position, as galata-markets served it.
#[derive(Debug, Clone, PartialEq)]
pub struct Holding {
    /// `hyperliquid`, `derive-xyz`, or any venue galata-markets serves.
    pub venue: String,
    /// The account's alias.
    pub account: String,
    /// The instrument as the venue names it.
    pub instrument: String,
    /// Signed units of the instrument.
    pub amount: f64,
    /// The venue-stated delta per unit, where the venue states greeks.
    pub delta: Option<f64>,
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

/// A position's factor, or why it has none.
pub fn factor(h: &Holding) -> Result<String, Unmeasured> {
    let raw = if states_greeks(&h.venue) {
        h.instrument.split('-').next().unwrap_or("")
    } else {
        // A HIP-3 name may still carry its dex prefix: `xyz:NVDA` is NVDA.
        h.instrument.rsplit(':').next().unwrap_or("")
    };
    if raw.is_empty() || !raw.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(Unmeasured::new(
            h.name(),
            "its risk factor cannot be read from its name",
        ));
    }
    Ok(raw.to_string())
}

/// A position's signed units of its factor, or why it has none.
pub fn units(h: &Holding) -> Result<f64, Unmeasured> {
    if states_greeks(&h.venue) {
        match h.delta {
            Some(d) => Ok(h.amount * d),
            None => Err(Unmeasured::new(
                h.name(),
                "its venue states no delta for it",
            )),
        }
    } else {
        Ok(h.amount)
    }
}

/// The book: each factor's netted exposure, the gross, and what could not be
/// valued.
#[derive(Debug, Clone, PartialEq)]
pub struct Book {
    /// Factor → netted exposure in USD, for every factor that could be valued.
    pub exposures: BTreeMap<String, f64>,
    /// Σ|exposure| over positions before netting; `None` when a position
    /// could not be valued.
    pub gross_usd: Option<f64>,
    /// What could not be valued, and why.
    pub unmeasured: Vec<Unmeasured>,
}

/// The book from its holdings and each factor's price in USD.
pub fn book(holdings: &[Holding], prices: &BTreeMap<String, f64>) -> Book {
    let mut exposures: BTreeMap<String, f64> = BTreeMap::new();
    let mut gross = 0.0;
    let mut unmeasured = Vec::new();
    for h in holdings {
        let valued = factor(h).and_then(|f| {
            let u = units(h)?;
            let price = prices
                .get(&f)
                .copied()
                .ok_or_else(|| Unmeasured::new(h.name(), format!("no price for its factor {f}")))?;
            Ok((f, u * price))
        });
        match valued {
            Ok((f, usd)) => {
                *exposures.entry(f).or_insert(0.0) += usd;
                gross += usd.abs();
            }
            Err(why) => unmeasured.push(why),
        }
    }
    unmeasured.sort();
    let gross_usd = unmeasured.is_empty().then_some(gross);
    Book {
        exposures,
        gross_usd,
        unmeasured,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hl(instrument: &str, amount: f64) -> Holding {
        Holding {
            venue: "hyperliquid".into(),
            account: "main".into(),
            instrument: instrument.into(),
            amount,
            delta: None,
        }
    }

    fn derive(instrument: &str, amount: f64, delta: Option<f64>) -> Holding {
        Holding {
            venue: "derive-xyz".into(),
            account: "sub1".into(),
            instrument: instrument.into(),
            amount,
            delta,
        }
    }

    fn prices() -> BTreeMap<String, f64> {
        [
            ("BTC".to_string(), 90_000.0),
            ("ETH".to_string(), 1_600.0),
            ("NVDA".to_string(), 180.0),
        ]
        .into()
    }

    #[test]
    fn a_hedge_across_venues_nets_and_gross_counts_both() {
        let b = book(
            &[hl("BTC", 2.0), derive("BTC-PERP", -0.5, Some(1.0))],
            &prices(),
        );
        assert_eq!(b.exposures["BTC"], 1.5 * 90_000.0);
        assert_eq!(b.gross_usd, Some(2.5 * 90_000.0));
        assert!(b.unmeasured.is_empty());
    }

    #[test]
    fn an_option_counts_by_its_delta_per_contract() {
        // Per contract: a short put of 10 contracts at delta −0.3 is long 3 ETH.
        let b = book(
            &[derive("ETH-20261225-2000-P", -10.0, Some(-0.3))],
            &prices(),
        );
        assert!((b.exposures["ETH"] - 3.0 * 1_600.0).abs() < 1e-9);
    }

    #[test]
    fn a_hip3_market_is_its_ticker_without_the_dex() {
        assert_eq!(factor(&hl("xyz:NVDA", 1.0)).unwrap(), "NVDA");
        assert_eq!(factor(&hl("NVDA", 1.0)).unwrap(), "NVDA");
    }

    #[test]
    fn what_cannot_be_valued_is_named_and_withholds_the_gross() {
        let b = book(
            &[
                hl("BTC", 1.0),
                derive("ETH-20261225-2000-P", -10.0, None),
                hl("SOL", 3.0),
            ],
            &prices(),
        );
        assert_eq!(b.gross_usd, None);
        assert_eq!(
            b.unmeasured,
            vec![
                Unmeasured::new(
                    "derive-xyz/sub1 ETH-20261225-2000-P",
                    "its venue states no delta for it"
                ),
                Unmeasured::new("hyperliquid/main SOL", "no price for its factor SOL"),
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
            delta: None,
        };
        assert_eq!(book(&[other], &prices()).exposures["ETH"], 1_600.0);
    }
}
